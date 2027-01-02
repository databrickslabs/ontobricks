# OntoBricks User Guide

<!-- toc -->
**Contents**

- [Introduction](#introduction)
- [Prerequisites](#prerequisites)
- [Settings: Lakehouse Health (Registry permissions)](#settings-lakehouse-health-registry-permissions)
- [Documents](#documents)
- [Pages](#pages)
- [Application Workflow](#application-workflow)
- [Step 1: Design Ontology](#step-1-design-ontology)
- [Step 2: Map Data Assets (Context → Setup → Initialize)](#step-2-map-data-assets-context--setup--initialize)
- [Step 3: Graph (Sync & Explore)](#step-3-graph-sync--explore)
- [Step 4: Intelligence (Cohorts, Discovery & Simulation)](#step-4-intelligence-cohorts-discovery--simulation)
- [Context Management & Version Control](#context-management--version-control)
- [Best Practices](#best-practices)
- [GraphQL API](#graphql-api)
- [MCP Server (Databricks Playground)](#mcp-server-databricks-playground)
- [Example: HR Domain](#example-hr-domain)
- [Settings Reference](#settings-reference)
- [Troubleshooting](#troubleshooting)
- [Keyboard Shortcuts](#keyboard-shortcuts)
- [Support](#support)
- [Automated triple-store pipeline (merged)](#automated-triple-store-pipeline-merged)
- [Automated Triple Store Creation](#automated-triple-store-creation)
- [Ontology import (merged)](#ontology-import-merged)
- [Importing Ontologies](#importing-ontologies)
- [Feature inventory](#feature-inventory)
<!-- /toc -->

## Introduction

OntoBricks is a visual tool for designing ontologies, mapping them to Databricks tables, generating R2RML mappings, synchronizing data to a triple store, and exploring your graph viewer visually. This guide walks you through the complete workflow.

## Prerequisites

Before starting, ensure you have:
- Access to a Databricks workspace
- [Personal access token](https://docs.databricks.com/aws/en/dev-tools/auth/pat) from Databricks
- [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) ID
- Catalog and schema with tables to map

## Settings: Lakehouse Health (Registry permissions)

The **Settings → Lakehouse → Health** tab validates whether the application
principal has the [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) permissions required to operate on the saved
Registry location (`catalog.schema`).

### What Health checks

Health uses the Unity Catalog effective-permissions API on the configured
Registry schema and evaluates this operational permission set:

- `USE CATALOG`
- `USE SCHEMA`
- `CREATE TABLE`
- `CREATE VIEW`
- `SELECT`
- `MODIFY`

`ALL PRIVILEGES` is expanded and treated as satisfying the full set. Inherited
grants (for example from catalog-level assignments) are accepted.

### Principal resolution

In [Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/), Health checks permissions for `DATABRICKS_CLIENT_ID`.
Outside Databricks Apps, it falls back to the authenticated Databricks user.
The resolved principal is shown in the Health panel.

### Operational status semantics

- **Operational** means all six required permissions are granted.
- **Missing permissions** means at least one required permission is not granted.
- API/auth/network issues are shown as diagnostic Health results and do not
  represent domain data problems.

### What Health does not check

The Health tab is intentionally domain-independent. It does not inspect:

- domain assets or Objects inventory
- R2RML VIEW existence or content
- data-table or inferred-table existence
- row counts
- [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) state
- materialization mode

Use the **Lakehouse → Objects** tab for asset inventory and object-level
visibility. The inventory includes only domain versions configured with the
Lakehouse backend; UC objects belonging to [Lakebase](https://docs.databricks.com/aws/en/oltp/) or Neo4j versions are
excluded. Health answers only one question: "Can this principal operate on the
configured Registry schema?"

## Documents

Use **Context → Documents** to upload specifications, glossaries, and other
evidence for ontology Generate and Mapping. OntoBricks parses each supported
file once after upload and stores **only the parsed text** in [Lakebase](https://docs.databricks.com/aws/en/oltp/) (the
original binary is **not** retained). Both agents then read the same durable
parsed text; agent runs never re-parse the source. You can view a document's
parsed content directly on the Documents page, upload new files, and **purge one
or several documents at once** (multi-select). There is a **10 MB per-file upload
limit**, and previews show the parsed text only — there is no binary download.

The document list shows one of three states:

- **Parsing** — extraction is running; the page refreshes status automatically.
- **Ready** — the document can be viewed and selected as agent evidence.
- **Parse failed** — the parsed text could not be produced; use **Retry** after
  fixing warehouse access or a transient parser issue.

The Documents page lists the supported import types:

- **Parsed by Databricks** (`ai_parse_document`, text extracted once):
  PDF, Word (`.docx`, `.doc`), PowerPoint (`.pptx`, `.ppt`), and images
  (`.png`, `.jpg`, `.jpeg`).
- **Read as text** (UTF-8, ready immediately): `.txt`, `.md`, `.csv`, `.json`,
  `.xml`, `.html`, `.css`, `.js`, `.ts`, `.py`, `.sql`, `.log`, `.yaml`, `.yml`,
  `.toml`, `.ini`, `.cfg`, `.ttl`, `.owl`, `.rdf`.

The file picker is filtered to these extensions. Any other type is rejected with
*Unsupported document type* and is not sent to Generate or Mapping. Creating a new
domain version copies the parsed documents forward.

## Pages

Use **Context → Pages** to search [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) Knowledge Pages (Genie Ontology
pages) and build the list that should later feed **Ontology → Generate**. The
screen does **not** dump every page up front: use the **Genie Pages search**
(title / synonym / keyword, optional Databricks Domain and state), **Add**
matches to **Pages for Ontology Generate**, then **Save selection**. The saved
set lives on the context as `domain.info.knowledge_pages` (title, domain, state,
description, synonyms — not the page body). Preview loads the Markdown body on
demand.

On **Ontology → Generate**, the **Pages** tab lists this curated set (all
included by default). Uncheck any page to skip it for that detect run. Included
page bodies are fetched from Databricks and passed to the detection agent as
additional documentation (alongside Documents and guidelines).

Requires Databricks authentication and permission to list Knowledge Pages
(account Manage Discover, or MANAGE DOMAIN when filtering by a Databricks Domain).

## Application Workflow

OntoBricks follows a clear, four-stage workflow designed to separate safe drafting from live consumption:

```
1. Design Ontology → 2. Initialize (Map & Virtual Graph) → 3. Explore & Validate → 4. Publish & Serve
```

### Initializing vs. Publishing (For Business Users)

If you are building or governing a knowledge graph, it helps to think of **Initialize** and **Publish** as two separate rooms:

- **Initialize** (`Context → Setup → Initialize`) is your **private workshop (Draft)**.
  1. Connect your ontology entities and relationships to your Databricks tables (manually in the **Mapping** or **Items** tabs, or automatically with **Auto-Map**).
  2. Click **Initialize**. OntoBricks exposes a **virtual graph** directly over your Lakehouse tables — **no data is copied**, so it always reflects your latest tables.
  3. Open the **Playground** (`Explorer`, `Query`, `Chat`, `Data Quality`, `Business rules`, `Intelligence`) to inspect the graph, check data quality, and test your business rules safely.
  4. Any manual edits or test inferences you run while drafting live in the Draft's **Overridden Graph** (visible under `Initialize → Overrides`). They are strictly for exploration and testing and are **never** pushed automatically to your consumers.

- **Context Backend** (`Context → Setup → Context Backend`) is where you choose **where the published graph will live** once you go live:
  - **Lakehouse** — stays in Databricks Unity Catalog (virtual view by default, or an optional materialized copy).
  - **Lakebase** — fast, low-latency serving for interactive apps, APIs, and AI agents.
  - **Neo4j** — property-graph serving for native graph workloads.
  - You can also turn on the **Search cache** here to speed up Explorer, GraphQL, and MCP lookups.

- **Publish** (`Context → Governance → Publication`) is **opening the doors to everyone**.
  1. Track your progress at a glance in **Context → Setup → General** (*Context Stage*: Draft → Initialize → Published Graph) or in **Context → Governance → Publication**.
  2. Submit your draft for review if your team uses approvals (reviewers can comment in **Discussions**), then click **Publish**.
  3. **Business Rules run automatically on Publish**: The Publication workflow shows a read-only list of all enabled **Simple (IF-THEN)** and **Complex (SPARQL)** rules from **Ontology → Rules & constraints → Business Rules**. When you publish, OntoBricks loads your clean mapped data onto the chosen serving backend, runs those enabled rules directly on it, and rebuilds the search cache if enabled.
  4. **Virtual entities check**: If your context uses virtual entities from another context, that source context must be published first.
  5. **One live version at a time**: Publishing a new version automatically returns any previously published version of the same context to Draft, so consumers (Explorer, APIs, MCP agents) always see one authoritative version.
  6. **Inspect what happened**: Every publish and refresh is logged in **Context → Collaboration → Audit trail → Publication** (and in **Publication → Audit**). Click the eye icon (**View publication details**) on any entry to see total triples loaded, duration, each step's status, and per-rule inferred/removed counts.
  7. **Keep it fresh**: Whenever your underlying tables or enabled business rules change, click **Refresh Backend** in the Publication page header (the same action as **Refresh serve** on Context Backend; or schedule automatic refreshes in **Settings → Automation → Scheduler**) — no need to create a new version.

### Settings page navigation behavior

The unified top chrome (`#obSubnav`) is always visible (brand, Activity, User).
Domain chrome inside it is mutually exclusive:

- On **Settings** or **Home** with a loaded domain, it shows **Back to context**
  (`#settingsDomainReturnLink`) and hides the workspace rail.
- On **Settings** or **Home** with no loaded domain, domain chrome stays hidden.
- On workspace pages with a loaded domain, the right side shows Context + version,
  Open, Close, Save, then the **app switcher** (Context, Ontology, Graph, Intelligence,
  and Settings for admins).
- On workspace pages with no loaded domain, domain chrome stays hidden.
- The app switcher always opens that workspace's **Home** page
  (`?section=home`), which groups features by the same sidebar menu sections
  (short explanations and Help Center links on each tile). Settings is
  admin-only in the switcher.
- Hitting a workspace URL (`/domain/`, `/ontology/`, `/dtwin/`) with no
  domain in session immediately redirects to Home. Legacy `/mapping/` URLs
  redirect into Context → Setup → Initialize when a domain is loaded, or Home when not.
  Settings, About, and Home stay reachable without a domain.

Clicking **Back to context** opens the same Workspace Map modal used by the
domain context target. If JavaScript is unavailable, it safely falls back to
`/domain/`.

---

## Step 1: Design Ontology

Navigate to the **Ontology** page by clicking "Ontology" in the navigation bar.

Product conventions (class `name` vs `rdfs:label`, instance `{Class}/{id}`,
`ontobricks:` annotations, consumed vs leftover RDF) are catalogued in
[Ontology specifics](advanced_features.md#ontology-specifics).

### Option A: Studio (Recommended)

Open **Ontology → Studio** for the interactive ontology canvas. Use the toolbar **View** dropdown to show **All** entities or filter to a saved **Business View**. To rename a Business View, open the dropdown and click the pencil next to it (not available to viewers). Create a Business View from a multi-selection (right-click → Create Business View); the dropdown switches to that view and filters the canvas. Creating an ontology group also snapshots a Business View named `Group_<groupName>`; selecting that view shows the group's current members (live membership) only; links between members, including inheritance, are drawn. Manage entity groups from the Studio **Groups** toolbar button (create/edit/delete). Assign an entity to a group from the right pane **General** tab or via right-click → **Add to group** (works with multi-select too). When an entity already belongs to a group, right-click also offers **Remove from group**. An entity can belong to only one group. Collapsed groups use the **+** badge on a member node (group circle with **+** to expand). The toolbar **expand/collapse all groups** button collapses every group, or expands them all when they are already collapsed.

#### Creating Entities

1. Right-click the empty canvas and choose **Add Entity**
2. Create the entity in the modal; it appears on the canvas
3. **Edit the entity ID** by clicking on it
4. **Add attributes** using the + button on the entity
5. **Move entities** by dragging them around the canvas

An entity or relationship **ID** is also the local part of its URI. Renaming one updates its URI to the new ID and keeps its mappings attached; the URI is then used by the triples built afterwards, so run a build again after a rename. The freed ID can be reused without creating a duplicate URI. A **reused** IRI, one imported from another context or vocabulary or any IRI outside the context Base URI, never changes: a lock next to the IRI in the detail panel shows it, and renaming only changes the ID and label here.

#### Customizing Entities

Each entity supports:
- **Icon**: Click the icon button (🎨) to select an emoji
- **Auto-Map Icons**: In the **Model** view, click the smiley face button (😊) in the toolbar to automatically assign emoji icons to all entities that still have the default icon. This uses the LLM saved in **Context → Configuration → AI**. With **No LLM** selected, the control stays visible but unavailable.
- **Description**: Click the description button (📝) to add notes
- **Attributes**: Add data properties directly on the entity
- **Allowed values**: Turn a text attribute into an enumeration, see below

#### Allowed Values (Enumerations)

A text attribute can be limited to a list of values, for example `open`, `shipped`, `closed`:

1. Open the entity and go to the **Attrs.** tab
2. Click the list button next to the attribute. It shows the number of values once there are some
3. Enter each **value**, and optionally a **label**, a **notation** and a **definition**

The source of the values is either **Own values** (the list above) or **Code list** (a shared list, see below). One attribute uses one of the two.

How the list is used:

- Values are compared exactly, so `Open` and `open` are different. An empty value is not a violation; add a completeness rule if the attribute is required.
- Child entities follow the list of the entity that declares the attribute. They show it read-only.
- **Data Quality** checks it with a rule that follows the attribute, so there is no rule to create.
- **Mapping Diagnostics** lists the source values that are not in the list.
- The OWL export writes it as an `owl:oneOf` datatype, and import reads it back. Only text values are supported: a list of numbers or dates in an imported file is ignored, and the attribute is imported without it.

#### Entities across contexts

Administrators open **Semantic** from the user menu (under **My Tasks**), then **Across contexts → Entity usage**, to see the entities of every context. The **Version** filter picks what is read: the latest **Published version** of each context (default; contexts never published are left out), its **Latest version** whatever the status, or **All** versions grouped by context. Unsaved changes do not appear. Entities whose names differ only by case or separators (`Order_Item`, `OrderItem`) count as the same entity.

- **Constellation**: contexts sit on the outer ring and each entity is pulled towards the contexts that use it. Click an entity to compare its definitions and attributes, or a context to list its entities. Above 60 entities, those used in a single context are not drawn; each context shows how many it has.
- **Matrix**: one row per entity and one column per context, showing how each context uses the entity. The entity names and the headers stay in view while you scroll.

| Type | Meaning |
|------|---------|
| **Shared** | A link, a copy, a bridge or a common IRI ties all its contexts together |
| **Partly shared** | Some contexts are tied together, others define it on their own |
| **Same name only** | Each context defines it on its own: check that it means the same thing |
| **One context** | No other context has an entity with this name |

Each context uses an entity in one of these ways. The links of the Constellation, the cells of the Matrix and the **Contexts** tab of the details use the same names:

| Usage | Meaning |
|-------|---------|
| **One context** | Defined here, with no exact namesake elsewhere |
| **Shared by IRI** | Own definition, tied to another context by a common IRI or because another context refers to it |
| **Virtual entity** | Read from another context, nothing is stored here |
| **Bridge** | Own definition, with a bridge to an entity of another context |
| **Copied** | Imported from another context, then independent |
| **Full duplicate** | Same name (ignoring case) and same attributes as in another context, with nothing tying them |
| **Simple duplicate** | Same name (ignoring case) but different attributes, with nothing tying them |

#### Code Lists (Shared Value Lists)

A code list is a named set of values that several attributes can share, for example an *Order status* list used by `Order.status` and `Invoice.status`. Changing the list updates every attribute that uses it.

Administrators manage them with a context open, in **Semantic → Vocabularies → Code lists** (user menu, under **My Tasks**):

1. Click **New list** and enter a **name**. The **IRI** is filled in from the global Base URI (Settings) and the name; you can change it until the list is saved. Then add concepts. Each concept has a **label**, a **notation** and an optional **definition**. A concept needs a label or a notation.
2. On an attribute, open the list button, choose **Code list**, then pick the list and whether the attribute reads the **Notation** or the **Label** of each concept. A preview shows the values it accepts.
3. **Edit** changes a list. **Delete** is refused while an attribute still uses the list; the row shows which attributes use it.

Import and export use SKOS (`skos:ConceptScheme` and `skos:Concept`). The **Semantic > Import** page (SKOS import) merges a file into the context: lists with the same URI are updated, others are added, nothing is deleted. **Export** downloads every list in Turtle, RDF/XML or JSON-LD. Lists are local to the context; a list is not shared with another context.

Notes:

- The hierarchy of a SKOS file (`skos:broader`) is kept in the data but not shown in the editor.
- Code lists hold text values only, like the own values above.

#### Creating Relationships

1. Click and drag from one entity's connector (○) to another
2. A relationship line is created between them
3. **Edit the relationship ID** by clicking on the label
4. **Add relationship attributes** using the + button on the relationship

#### Creating Inheritance Links

Inheritance links represent class hierarchies (rdfs:subClassOf):

1. Click the **△ (Inheritance)** button in the toolbar to activate inheritance mode
2. **Drag from a parent entity's connector** to a child entity
3. A dotted line with a hollow arrow appears from parent to child
4. **Child entities automatically inherit** all attributes from the parent (displayed as read-only)
5. Click the inheritance arrow to **reverse the direction** if needed

**Example**: Create an "Employee" entity that inherits from "Person":
- Person has attributes: name, email
- Employee inherits name and email from Person, plus its own attributes: employeeId, salary

#### Relationship Direction

Each relationship has a direction button showing:
- **→** Forward: From source to target entity
- **←** Reverse: From target to source entity
- **↔** Bidirectional: Both directions

Click the direction indicator to cycle through options.

#### Canvas Controls

- **Zoom**: Use the mouse wheel or zoom buttons
- **Pan**: Click and drag the background
- **Auto Layout**: Click the grid icon to organize entities
- **Center**: Click the center button to fit all entities in view
- **Minimap**: Toggle the minimap for navigation

#### Auto-Save

All changes in the Design view are automatically saved. You'll see a brief "Saving..." indicator when changes are persisted.

### Ontology Studio map (full graph)

Open **Ontology → Studio** for the force-directed map of every class. This is the full-ontology map, not a single Business View canvas.

**Inherited relations**

If `Employé` inherits from `Personne` and `Personne` has `habiteÀ → Ville`, Studio and Mapping draw a dashed `Employé → Ville` edge. The entity panel lists it as inherited from `Personne` (read-only). Mapping reuses `Personne`’s `habiteÀ` mapping — there is no second SQL on `Employé`. OWL export still declares `rdfs:domain Personne` and `Employé rdfs:subClassOf Personne`.

**Instance IRI scope**

By default every mapped class mints its own instance URIs (`…/Azienda/{id}`), so a parent and a subclass mapped with the same ID become two separate nodes. Set **Context → Configuration → Identity → Instance IRI scope** to **Per hierarchy** to mint instance URIs from the root class instead (`…/Parte/{id}` for an `Azienda`). A parent and a subclass that share an ID then become one node carrying both types and all their relationships. Sibling subclasses under the same root must use distinct IDs, otherwise their instances merge; Context → Setup → Initialize → Diagnostics flags mapped siblings with an `identity_scope` warning. Changing the scope requires rebuilding the Knowledge Graph.

**Select**

1. Click an entity to select only that entity and open its detail panel (1-hop neighbourhood highlight stays as today).
2. Click the toolbar **Select** button (bounding-box icon) to enter select mode: clicks toggle entities and an empty-canvas drag draws a marquee, without holding a modifier. Click the button again to leave select mode.
3. Hold **Ctrl** (Windows/Linux) or **Cmd** (macOS) and click an entity to add or remove it (works even when select mode is off). Modifier-click does not open the panel.
4. Hold **Ctrl/Cmd** and drag on empty canvas to draw a marquee. On mouseup the selection becomes every entity whose node sits inside the rectangle. A marquee that contains no entities leaves the current selection unchanged.
5. Click empty canvas to clear the selection. Press **Escape** to clear a multi-selection. If connection mode is active, Escape ends connection mode first.

**Move and delete**

1. Drag any node that is already in a multi-selection to translate every selected node by the same amount.
2. Right-click a selected set to open the multi-select menu. Choose **Delete N entities**, confirm once, and the map saves once. Cancel leaves the ontology unchanged.

**Create a Business View from the selection**

1. Right-click a multi-selection and choose **Create Business View**.
2. OntoBricks creates a view named `Auto_Selection`. If that name already exists, it uses `Auto_Selection_1`, `Auto_Selection_2`, and so on.
3. The view contains **only** the selected entities. Object-property and inheritance links are included only when **both** endpoints are selected. Neighbours are not pulled in.
4. The app then switches to **Business Views** with that layout. Right-click a **single** entity still creates `Auto_<entityName>` plus that entity's 1-hop neighbourhood.

**Add an entity (create or reuse)**

1. Right-click the empty canvas and choose **Add Entity** (hidden for viewers and read-only versions). The modal has two tabs.
2. **Create from scratch** (default): type the name. The name is checked here and in every other registry context as you type. A name already used here is refused. A name used in another context shows the matching context and version, with **Copy** or **Link** buttons. Otherwise **Create entity** opens the entity form with the name filled in.
   - **Find an existing term** (top of the tab) searches the classes already in this ontology, including copied or linked entities and imported vocabularies, by label, local name, full IRI or `prefix:localName` (for example `foaf:Agent`). Each result shows its label, full IRI and origin. Terms that share a label with another IRI are flagged so you pick by IRI.
   - Picking a class that is **already an entity here** never creates a duplicate: choose **Open entity**, or **Use as parent class** to make it the parent of the entity you are creating.
   - Picking a class that is only **referenced by IRI** (for example the superclass of an imported class that is not an entity yet) fills the name with its local name. **Create entity** then creates it with that **original IRI**, and the subclass link resolves to it. Changing the name drops the reuse, and the entity gets an IRI under this context's Base URI.
   - Example: an imported `Person` declares `foaf:Agent` as its parent. Search `foaf:agent`, pick it, and click **Create entity**: the new `Agent` entity has the IRI `http://xmlns.com/foaf/0.1/Agent`.
3. **Reuse existing**: pick a **Source**. Under **Registry contexts**, pick a context, then the **Version** to import from (standard vocabularies are listed separately, see below). The version is always set: the latest one is preselected, and you can pick an older one. The context you have open is not offered. Every imported entity keeps that version: a virtual entity is always read from the version it was imported from, even when the source context has newer versions.
4. Tick the entities to import. The right column lists, for each ticked entity, its related entities (relationships, parent, children); tick any of them to import them too.
5. Each ticked entity has a mode:

   | Mode | Shown when | What it does |
   |------|------------|--------------|
   | **Copy** (default) | The name is free here | Adds a local copy that you map in this context. |
   | **Keep existing** (default) | The name already exists here (**Exists** badge) | Copies nothing; the existing entity is the endpoint of the imported relationships. |
   | **Virtual** | Always | Adds a *reference* entity mapped in its source context (see [Virtual entities](#virtual-entities)). When the name already exists here, the local entity becomes the reference and takes the IRI of the source entity (when the source class still carries an IRI minted in another namespace, e.g. after a clone, the IRI it should have under the source's Base URI is used; every mapping, constraint, SHACL shape and rule that used the old IRI is updated); if it was mapped, the modal warns that its local mapping becomes inactive (**Unlink** reactivates it and keeps the source IRI). Rebuild the graph afterwards so instance IRIs follow. |
   | **Rename** | The name already exists here | Copies the entity under a new name (prefilled with `<name>_<context>`). |

   The footer reads *N entities, N virtual entities and N relationships will be added*.
5. Click **Import**. A notification sums up the imported, virtual and relationship counts, and a second one lists what was kept or skipped.

What is imported:

- **Copies** keep their source URI (a rename rewrites the local name under the source namespace), their attributes, icon, description and parent (when the parent is imported or already exists here), and record their origin in `importedFrom`.
- A **relationship** is created when both endpoints are imported or already exist here, at least one of them is new, and the relationship name is free. Relationships to and from a virtual entity are created too.
- Mappings, rules, constraints and groups are not imported.

**Standard vocabularies (SKOS, DCTERMS, PROV-O)**

Three W3C/DCMI vocabularies are available as read-only import sources. They are listed first in the **Source** dropdown, under **Standard vocabularies**, and they work without the registry. OntoBricks does not ship the vocabulary files: you load the official file once per session, by upload or by download.

| Vocabulary | Namespace | What it provides | Official file | License |
|------------|-----------|------------------|---------------|---------|
| **SKOS** | `http://www.w3.org/2004/02/skos/core#` | Concept schemes and concepts, with `broader`, `narrower`, `related`, `inScheme` and the mapping relations (`exactMatch`, `closeMatch`…) | [skos.rdf](https://www.w3.org/2009/08/skos-reference/skos.rdf) (2009-08-18) | [W3C Document License (2023)](https://www.w3.org/copyright/document-license-2023/) |
| **DCTERMS** | `http://purl.org/dc/terms/` | DCMI Metadata Terms: `Agent`, `LicenseDocument`, `Location`… and metadata relations such as `creator`, `publisher`, `license`, `isPartOf` | [dublin_core_terms.ttl](https://www.dublincore.org/specifications/dublin-core/dcmi-terms/dublin_core_terms.ttl) (2020-01-20) | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |
| **PROV-O** | `http://www.w3.org/ns/prov#` | Provenance: `Entity`, `Activity`, `Agent` and relations such as `wasGeneratedBy`, `used`, `wasAttributedTo`, `wasDerivedFrom` | [prov-o.ttl](https://www.w3.org/ns/prov-o.ttl) (2013-04-30) | [W3C Document License (2023)](https://www.w3.org/copyright/document-license-2023/) |

1. Choose a vocabulary. A blue notice links to its official file and licence, and shows whether it is loaded.
2. Load the file, the first time in a session:
   - **Upload the official file**: pick the `.ttl` or `.rdf` file you downloaded from the link above. This works without internet access on the server.
   - **Fetch from official URL**: the server downloads the file and uses it only if its SHA-256 checksum is the expected one.

   The notice then says *Official file*, or *Loaded, differs from the official file* when you uploaded another edition. In that case the copied items record the checksum of your file instead of the official version.
3. Tick classes in the entity list. Each row shows the compact name (e.g. `prov:Activity`) and the published definition.
4. Under **Relationships**, tick the object properties to add (e.g. `dcterms:creator`). Datatype and untyped properties (e.g. `dcterms:title`, `dcterms:relation`) are not offered; the note under the list counts them. Properties whose IRI or name already exists here are shown disabled with an **Exists** or **Name in use** badge.
5. Click **Import**. Vocabulary terms can only be **copied**: **Link** and **Rename** are not available.

What is copied:

- Every class and relationship keeps its **official IRI** (e.g. `http://www.w3.org/ns/prov#Activity`), its label and its description. The description is the `rdfs:comment`, or the published definition (`skos:definition`, `prov:definition`, `prov:editorsDefinition`) when there is none. IRI alignment never moves these IRIs, and they survive OWL export and re-import.
- Relationships between ticked classes come along (e.g. `prov:wasGeneratedBy` from `Entity` to `Activity`). A ticked relationship binds its domain or range only to a class here that has the **same IRI** as the declared one; otherwise that side stays empty and you can set it yourself.
- Datatype properties with a domain become attributes of the copied class (e.g. `prov:startedAtTime` on `Activity`).
- The vocabulary prefix (`skos`, `dcterms`, `prov`) is added to the ontology prefixes, and the copied items record `importedFrom` with the vocabulary and its version. The entity panel shows the vocabulary as the source.
- XSD datatypes are not a vocabulary source: they stay attribute types.

The loaded files stay in your session only: they are not exported and not saved to the registry. The terms you copied are part of your ontology and stay in it. Importing PROV-O terms adds provenance *classes* to your ontology; it does not record runtime provenance of OntoBricks builds.

### Option B: Form-Based Interface

#### Configure Basic Information

1. Click **General** in the sidebar
2. Enter an **Ontology Name** (e.g., "MyOrganization")
   - Used in the URI and file naming
3. The **Base URI** is auto-generated from:
   - The **Default Base URI** (from Settings)
   - The context name
   - Format: `{default base URI}/{ContextName}#`
   - Example: `https://databricks-ontology.com/MyOrganization#`
   - Toggle the **Custom** switch on **Context → Configuration** (Global tab) to enter a custom URI

#### Add Classes (Entities)

1. Click **Entities** in the sidebar
2. Click **Add Class** button
3. Enter:
   - **Name**: Class identifier (e.g., "Person", "Department")
   - **Label**: Human-readable name (optional)
   - **Icon**: Select an emoji/icon for visualization
   - **Description**: Brief description of the entity
4. **Add Attributes**: Use the attributes section to add data properties
5. Click **Apply** to write the class into the session

**Example Classes:**
- 👤 Person (represents people in your organization)
- 🏢 Department (organizational units)
- 📋 Project (work projects)

#### Add Relationships (Object Properties)

1. Click **Relationships** in the sidebar
2. Click **Add Property** button
3. Enter:
   - **Name**: Relationship identifier (e.g., "worksIn", "manages")
   - **Source**: Select the source entity (OWL domain) from the dropdown
   - **Target (Range)**: Select the target entity from the dropdown
   - **Direction**: Choose Forward, Reverse, or Bidirectional
4. **Add Attributes**: Add relationship properties if needed
5. Click **Apply** to write the relationship into the session

**Reuse an existing relationship IRI.** The **Add Relationship** panel and the canvas **Create Relationship** dialog (drag from one entity to another) both have a **Reuse an existing relationship** search. It works like the Add Entity term search: it finds object properties of this ontology, including imported ones, by label, local name, IRI or prefix. Picking one locks its ID (the IRI stays the same while the ID equals the IRI's local name) and binds it to the source and target you choose. The relationship is updated in place, so no copy is made and no new IRI is created.

- A relationship with no source and target yet, or with only the matching side set, can be reused.
- A relationship that already links two entities can be reused between two others, for example `dcterms:creator` on Document → Person and on Dataset → Agent. It stays one relationship, with one ID, one label and one IRI.
- To add or remove pairs later, open the relationship and use **Also links** in the **General** tab. Deleting a link on the canvas, or one of its entities, only removes the pairs concerned.
- In Mapping, each pair has its own row and its own SQL query. Auto-Map only handles the first pair: map the others by hand. Excluding the relationship excludes all its pairs.

**Example Relationships:**
- worksIn (Person → Department)
- manages (Person → Project)
- collaboratesWith (Person ↔ Person)

### Advanced Features

OntoBricks provides advanced ontology features under the **Advanced** section in the sidebar.

#### If-Then Rules (Graphical Editor)

Click **Business Rules** in the sidebar to define IF–THEN inference rules.

**Exporting and importing rules.** The Business rules header has two controls:

- **Export** downloads `<domain>_rules.json`, one file with all Simple and Complex rules of the domain.
- **Import** opens a file picker and then a confirmation. Rules are matched by name: a rule with the same name is replaced, a new name is added. Each rule is validated on its own. Invalid rules are listed in the **Import summary** and skipped; the valid ones are still imported.

Simple rules are no longer written into the generated OWL. Use the rules file to move rules between domains. OWL files exported before this change still bring their Simple rules on import.
OntoBricks provides a **graphical D3-based editor** for building rules visually.
Rules are executed as **SHACL-AF** (SHACL Advanced Features); the editor shows
the generated SHACL-AF live as you build a rule.

1. Click **Add** to open the fullscreen rule editor
2. The editor has two panes:
   - **Left**: Interactive D3 graph showing your ontology classes and relationships
   - **Right**: Rule builder with **IF** (antecedent) and **THEN** (consequent) atom lists
3. **Building rules visually**:
   - Right-click a class or relationship on the graph to open the context menu
   - Choose **Add to IF** or **Add to THEN** to add atoms
   - Variable names (e.g., `?x`, `?y`) are assigned automatically
   - Click **Show SHACL code** to reveal a collapsible pane with the generated
     SHACL-AF for the rule; it updates live as you add atoms (hidden by default)
4. **Set attributes (THEN)**: beside adding relationships, a rule can set a
   **data property** to a literal value — add a row under **THEN &rarr; Set
   attributes**, pick the entity and attribute, and type the value (e.g.
   `priority = "high"`). This is a **replace** update: any existing value for
   that attribute on the matched entity is removed and the new one set.
5. **Action (THEN)**: the THEN part has an **Action** switch.
   - **Assert** (default) infers the THEN triples, as above.
   - **Remove** deletes the triples the IF part matches. Right-click the class,
     relationship or attribute to delete and choose **Add to THEN**; its variables
     stay bound by the **IF** conditions. For example, IF `Meter(?m)` and
     `Customer(?c)`, THEN `meterOf(?m, ?c)` with **Remove** deletes every
     `meterOf` link between a meter and a customer. THEN `Meter(?m)` removes the
     meter membership of each matched meter. A literal such as `status = "closed"`
     removes only the matching value.

     A removal is hidden through the same overrides as a Complex removal rule, and
     runs with the reasoning pipeline (not per entity). It is not a quality check,
     and it is not exported as SHACL-AF (the SHACL view and file omit it).
6. **Advanced rules**: rules using built-ins, negation, or derived classes that
   the visual graph cannot fully represent are shown read-only (their generated
   SHACL-AF is displayed and preserved on save).
7. Enter a **Rule Name** and optional **Description**
8. Click **Save Rule**

**View/Export**: Click the header **SHACL** button to open a modal
(same pattern as Data Quality → SHACL). It shows all rules as their generated
**SHACL-AF** Turtle (read-only, since transpilation is one-directional) and
Export downloads a `.ttl` file.

**Example IF-THEN Rules:**

```
Rule: InferGrandparent
Antecedent: Person(?x) ∧ hasParent(?x, ?y) ∧ hasParent(?y, ?z)
Consequent: hasGrandparent(?x, ?z)

Rule: InferManager
Antecedent: Person(?x) ∧ worksIn(?x, ?d) ∧ manages(?y, ?d)
Consequent: hasManager(?x, ?y)
```

Rules are compiled to **Spark/Postgres SQL** for execution in the Reasoning pipeline. The capability flags on `GraphDBBackend` reserve a slot for a future Cypher / Gremlin engine.

#### Complex Rules (SPARQL CONSTRUCT)

The **Complex** tab holds rules written as a SPARQL `CONSTRUCT { … } WHERE { … }`
query, for patterns the IF/THEN editor cannot draw (several inferred triples,
`OR` conditions, string tests, multi-triple `NOT EXISTS`). Undeclared prefixes
such as `:Order` or `ex:total` resolve against the domain's ontology; a
declared `PREFIX` keeps its IRI. The chat assistant writes ontology names in
the `:name` form, and an ontology IRI typed in full is shortened to `:name`
when the draft is updated, so it matches the stored triples.

Like Simple rules, Complex rules compile to Spark/Postgres SQL on the triple
store and only return triples that are not already in the graph. Only this
subset compiles:

- triple patterns that are connected through shared variables;
- `FILTER` with `=`, `!=`, `<`, `>`, `<=`, `>=` (numbers are compared as
  numbers), `&&`, `||`, `CONTAINS`, `STRSTARTS`, `STRENDS`, and
  `NOT EXISTS { … }` made of triple patterns;
- any number of triples in the `CONSTRUCT` head, each using variables bound in
  `WHERE`.

Anything else (`OPTIONAL`, `UNION`, `BIND`, `GROUP BY`, `LIMIT`, property
paths, variable predicates, sub-queries…) is refused: **Validate** shows the
reason, and an enabled rule cannot be saved until it compiles. A disabled rule
can still be saved, so an older rule that no longer compiles can be switched
off. If such a rule is still enabled, the reasoning run skips it and reports it
in the phase errors (`sparql_rules_errors`).

```sparql
CONSTRUCT { ?o a :LargeOrder . ?o :reviewStatus "pending" }
WHERE {
  ?o a :Order . ?o :total ?t .
  FILTER(?t > 10000 && NOT EXISTS { ?o :approvedBy ?m })
}
```

#### Removal Rules (SPARQL DELETE)

A Complex rule can also **remove** triples. Write a `DELETE` query in the rule
editor: the **Rule type** line reads **Remove triples (DELETE)** and the Preview
box appears. The first keyword of the query decides the rule type: `CONSTRUCT`
infers triples, `DELETE` removes them. A removal rule hides the stored
triples its pattern matches. It never changes the source tables: the hidden
triples are recorded as overrides in the `_overrides` table (Lakebase and Delta),
and the original triples stay in place underneath. On Neo4j the matching triples
are deleted from the property graph itself.

The chat assistant in the rule editor drafts removal rules too: ask it to
remove something and it writes the `DELETE`, and the **Rule type** line follows
the query. When your request does not say what should disappear, it asks
first: only the link, the entity itself (its class membership and the link the
condition uses), or only its class membership. If several relationships could
be the link you mean (for example `Contract hasMeter Meter` and `Customer owns
Meter` for "owned meters"), it then asks which one. It asks one question at a
time, and the question always appears above its answer buttons. You still
**Preview** before saving.

Three forms are accepted, each with no `INSERT`, `GRAPH` or property-path part:

```sparql
# 1. Every triple that matches the WHERE pattern
DELETE WHERE { ?m :meterOf :Customer_42 . ?m :status ?o }

# 2. Specific triples, written out
DELETE DATA { :m1 :meterOf :Customer_42 }

# 3. Template and pattern
DELETE { ?m :status ?o } WHERE { ?m :meterOf :Customer_42 . ?m :status ?o }
```

Rules to know before you save:

- **Guard**: at least one triple pattern must bind a subject or an object. A
  delete of a whole predicate (`DELETE WHERE { ?s :status ?o }`) is refused.
- **Preview first**: **Preview** counts the triples the rule would hide without
  writing anything. Save is available only for the query you previewed; editing
  the query clears the preview.
- **Confirmation**: a removal that would hide more than **10,000** triples needs
  the confirmation box ticked before it can be saved.
- **Removals follow the reasoning run**: a Build clears the rows that reasoning
  derived, removals included, and keeps your manual overrides. The enabled
  removal rules hide their triples again on the next reasoning run. Disabling a
  removal rule and running reasoning brings the triples back.
- **Applying a removal**: running reasoning from **Graph → Business rules** only
  selects the triples to hide; the execution report shows them as **N to hide**
  on the Complex Rules row, and the **Inferred** tab lists each one with a red
  **Removed** badge and the rule that selected it. Click **Materialise** with **Append to graph
  database** ticked to hide them. The **Write to Delta table** option exports
  inferred triples only, so it is not offered for a run that only removes.
- **Manual edits win**: a triple you added by hand (a user override) is kept. A
  removal rule does not hide it.
- **Same run**: in one reasoning run the removal rules run before the Complex
  `CONSTRUCT` rules. A `CONSTRUCT` rule reads the graph without the triples the
  removals match, so it does not derive new triples from data that the run is
  removing. This applies to a triple a user added by hand too, even though that
  triple is still kept in the graph.
- **Missing triples**: a `DELETE DATA` of a triple that is not in the graph is
  not an error. The run reports a warning (`removal_not_found`) in the results.
- **Literals** are matched on their lexical value only, so a typed literal in
  `DELETE DATA` must be written exactly as stored.

#### Expressions & Axioms

Click **Expr. & Axioms** in the sidebar to define OWL class expressions and axioms.

1. Click **Add Axiom** button
2. Select **Axiom Type**:
   - **Class Relationships**: Equivalent, Disjoint, Union, Intersection
   - **Property Relationships**: Inverse, Property Chain, Disjoint Properties
3. Configure subject, objects, and type-specific options
4. Click **Save Axiom**

**Example Axioms:**

| Type | Subject | Objects |
|------|---------|---------|
| Equivalent Classes | Employee | Person, hasJob |
| Disjoint With | Person | Organization |
| Union Of | Contact | Person, Company |
| Inverse Of | isParentOf | hasParent |
| Property Chain | hasGrandparent | hasParent, hasParent |

#### Sanity Checks

Open **Ontology → Sanity Checks** (last entry of the **Design** sidebar group) to lint the schema itself (not instance data). Checks are **advisory**: they never block save, mapping, Knowledge Graph build, or publish. Click **Refresh** after edits. Click a finding to jump to the entity, relationship, or group. Attribute findings open the owning entity when they have a domain. Orphaned attributes (no domain) are not listed under Relationships.

**Auto-fix.** Most findings show an **Auto-fix** button (and **Fix all** when a rule has two or more fixable findings). Clicking it opens a confirmation modal that explains the proposed change(s), offers ranked alternatives when a decision is needed (for orphan attributes: attach to an entity or remove), and applies only after you confirm. Mechanical rules (broken refs, naming) are fixed deterministically; judgement rules (descriptions, orphan ownership, near-duplicates) use the domain LLM when one is selected in **Context → Configuration → AI**. With **No LLM**, Auto-fix still works for mechanical rules, missing labels (humanised ID), and orphan attributes (entity picker + Remove). Conflicting allowed values (DC-W06) and deep hierarchy (DC-I05) have no Auto-fix: they need a manual decision.

| ID | Severity | What it flags |
|----|----------|----------------|
| DC-E01 | error | Parent class does not exist |
| DC-E02 | error | Property domain does not exist |
| DC-E03 | error | Object-property range does not exist |
| DC-E04 | error | Group member does not exist |
| DC-E05 | error | Subclass cycle |
| DC-E06 | error | Duplicate URI (same kind) |
| DC-W01 | warning | Orphan class (no parent, child, group, or property use) |
| DC-W02 | warning | Missing label |
| DC-W03 | warning | Property with no domain |
| DC-W04 | warning | Property with no range |
| DC-W05 | warning | Duplicate normalized name |
| DC-W06 | warning | Conflicting allowed values: the same attribute URI has different lists on several entities |
| DC-I01 | info | Missing description |
| DC-I02 | info | Class local name is not PascalCase |
| DC-I03 | info | Property local name is not camelCase |
| DC-I04 | info | Near-duplicate names (edit distance 1) |
| DC-I05 | info | Hierarchy deeper than 5 |

**Context → Governance → Publication** shows the same error / warning / info counts in its **Consistency checks** card (*Sanity Checks (advisory)* line), with an **Open** link to this section.

#### Evolve

Open **Ontology → Evolve** (after **Sanity Checks**) to check whether the loaded version can answer a business question and, when it cannot, to get a reviewed fix. Evolve reads a parent version of any status and never edits it: a fix becomes a new DRAFT version only when you accept it. It needs the Lakebase registry; evaluation also needs the Lakehouse (Delta) graph backend. Evolve is **off by default and hidden from the Ontology menus** until an admin ticks **Enable Ontology → Evolve (experimental)** in **Settings → Global → Experimental features** (admin only, applies to all users; the entry appears on the next page load). The page title carries an **Experimental feature** badge, and a **How it works** tab next to the working area walks through the five steps (question, coverage, proposal, evaluation on a copy, accept as DRAFT) with an energy example. If the graph backend is not Lakehouse (Delta), a note at the top explains that coverage and proposals still work but evaluation is unavailable.

1. **Question.** Type the question and edit the JSON intent directly, or — when an LLM is selected under Configuration → AI — use **Suggest intent (experimental)** to draft the typed intent (output entity, filters, aggregate) from the ontology and from the Genie Pages selected under Context → Pages for this version. Page quotes it relied on are shown under the question; a quote is kept only if it appears in the page word for word. The suggestion is a draft: edit the JSON before you check it. A path hint is kept only when a page quote backs it.
2. **Coverage.** **Check coverage** lists every requirement (entity, mapping, relationship, filter value, source access) with its state on the current source data. Hover a requirement, its state badge or the info icon next to a reason to see what it means and what to check (for example *class_not_mapped*: the version has no usable data mapping for that entity — a table and an id column — in Mapping). *Supported as is* means the preconditions hold, not that an answer is correct. When a link is missing, coverage profiles candidate joins in the data (declared keys first, then name and value checks).
3. **Proposed change.** **Propose a fix** (the default, deterministic path; needs no LLM) builds the rule-based fix from the best join. **Ask the assistant (experimental)** lets the LLM pick among the same profiled joins (up to three, best first), name the relationship and describe it in the words of your Genie Pages. It cannot write SQL; the mapping is always built from the checked columns. When more than one join is valid, the assistant ranks them and you must pick one (**Use this join**) before evaluating. Business meaning always shows *needs review*.
4. **Evaluation.** **Build and compare** builds the parent and the candidate into separate temporary graphs from the same source data, runs the question (and any protected questions) on both and compares each answer with the expected ids or a gold table. **Accept as a new draft version** creates the next DRAFT version; review and publish work as usual, and the review shows the evaluation it came from.

Genie Pages are read with your own access; a selected page you cannot read is listed as skipped. Page text can name a concept or settle which reading of a question is meant. It is never treated as proof that a join holds or that an answer is right.

**Known limitations**

- **Genie Page grounding is skipped in Databricks Apps.** Reading Genie Knowledge Pages as the signed-in user requires a Knowledge Pages OAuth scope, while the deployed app currently requests only the `sql` user scope. In Databricks Apps, selected Genie Pages are reported as *skipped* (`access_denied`) and the assistant runs from the ontology and profiled joins only; page grounding works when running locally.
- **Builds run as the app.** Evaluate checks source-table access as you before starting, then builds and queries the two temporary arm graphs as the app's service principal inside the registry UC schema until cleanup drops them. For row-filter/column-mask implications and registry schema grant recommendations, see [Deployment Guide §3.2.1](deployment.md#321--registry-schema-grant-review-when-ontology-evolve-is-enabled).
- **Cancel waits for a running build.** While an evaluation runs, a **Cancel** button next to *Build and compare* stops it. A cancel is checked before each graph build and before each question. A build that has already started finishes first, because the Delta build has no point where it can stop.
- **Temporary graphs are dropped when the evaluation ends**, whatever the result; the answers and the decision stay on the run. Use **Clean up** (drops the temporary graphs, keeps the run) or **Delete run** (drops them and removes the run, after a confirmation) in the run bar under *Check coverage*. The UI hides **Delete run** on accepted runs because they back the new version's review link. If a drop fails during evaluation or **Clean up**, the run keeps its current status and records leftovers in `manifest.relations_left` (background sweeps retry eligible leftovers until a pass makes no progress, then mark them `sweep_exhausted` so manual **Clean up** or **Delete run** is needed); if a drop fails during **Delete run**, the run is kept as *Cleanup failed* so you can retry once access is restored. A cleanup claim left by a dead worker can be taken over after 10 minutes. Operators should audit `SHOW TABLES … LIKE '*__evo*'` directly in UC rather than relying only on run status.
- **Restarts are noticed on the next visit.** If the app restarts during an evaluation, the run stays *Running* until someone next lists or opens an Evolve run. It is then marked *Interrupted* (after 5 minutes without a heartbeat), and the temporary tables it recorded are dropped shortly after, in the background, the next time the runs of that context are listed (the list itself does not wait for the drops). An interrupted run can be evaluated again.
- Evaluation needs the Lakehouse (Delta) graph backend. Questions with totals or with filters other than *equals* (greater than, less than, not equal) are reported as unsupported.

#### Data Quality (SHACL Shapes)

Click **Data Quality** in the sidebar to define data quality rules using W3C SHACL (Shapes Constraint Language).

1. Click **Add Shape** to create a new data quality shape
2. Select a **Category**:

| Category | Purpose | Example Constraints |
|----------|---------|---------------------|
| **Completeness** | Required fields exist | `sh:minCount 1` — every entity must have a label |
| **Cardinality** | Correct number of values | `sh:maxCount 3` — at most 3 phone numbers |
| **Uniqueness** | Values are unique | `sh:hasValue` — specific value required |
| **Consistency** | Type-correct references | `sh:class` — target must be of correct type |
| **Conformance** | Format compliance | `sh:pattern` — email must match regex; `sh:minInclusive` / `sh:maxInclusive` — monthly fee between 1 and 10; `sh:minLength` / `sh:maxLength` — code is 3 to 8 characters |
| **Structural** | Graph structure rules | `sh:closed` — no unexpected properties |

3. Select the **Target Class** and **Property** to constrain
4. Choose the **SHACL Constraint Type** (minCount, maxCount, pattern, datatype, class, hasValue, etc.)
5. Configure constraint-specific parameters
6. Optionally add **conditions** (conformance and consistency rules only) — see below
7. Set **Severity** (Violation, Warning, Info) and an optional **Message**
8. Click **Save**

**Conditional rules (the IF block)**: a conformance or consistency rule can be
guarded so it only applies to the instances matching a set of conditions —
*IF `status` = active AND `amount` > 1000, THEN `email` must match the pattern*.
Each condition is a property, an operator and a value. The **All / Any** toggle combines
the rows with AND or OR. Conditions may reference any attribute of the target
entity, or a relationship with the `exists` / `does not exist` operators. A rule
with no conditions applies to every instance, exactly as before.

**Rules from attributes**: an attribute with [allowed values](#allowed-values-enumerations) adds a conformance rule marked **From the attribute**. It is read-only here: edit the list on the attribute in Studio. The rule runs with the others, can be selected on its own, and is part of the SHACL export. Importing that export back does not duplicate it.

**Import/Export**: Shapes can be exported as W3C-compliant SHACL Turtle and imported from existing SHACL files. A guarded rule is exported as its own node shape with a SHACL-AF `sh:target [ a sh:SPARQLTarget ]`. Conditions are not reconstructed on import: the constraint comes back unguarded and the import result reports how many rules lost their conditions.

**Validation**: Shapes are executed in the Graph → Data Quality section. Every check is compiled to SQL and run against the triple-store VIEW, which the build creates whatever graph engine the domain uses, so a rule gives the same answer on [Lakebase](https://docs.databricks.com/aws/en/oltp/), Delta and Neo4j domains. The VIEW carries the triples mapped from your source tables; triples added by reasoning live in the graph store and are deliberately outside the scope of data quality. A numeric-range rule also reports a value that is not a number at all, since SHACL treats a value it cannot compare as a violation. A rule that cannot be compiled to SQL is listed with an info icon and no pass rate rather than counted as passing.

### Dashboard Mapping

You can assign Databricks dashboards to entity types for embedded visualization in the Knowledge Graph:

1. Go to **Ontology** → **Entities**
2. Select an entity type (e.g., Customer, Meter)
3. In the entity details panel, open **Links** and find the **Dashboard** section
4. Click **+ Add** (or **Change** when one is already linked) to open the dashboard picker
5. Select a dashboard from your Databricks workspace
6. If the dashboard has parameters, map them to entity attributes:
   - **Entity ID**: Maps the parameter to the entity's unique identifier
   - **Attribute Name**: Maps the parameter to a specific entity attribute
7. Click **Apply** (writes into the session; publish the domain to persist)

**Parameter Mapping:**
When a dashboard has filter parameters (e.g., customer_id, meter_id), you can map them to:
- `__ID__`: The entity's unique identifier (extracted from URI)
- Any attribute defined on the entity type

When viewing an entity in the Knowledge Graph visualization, the dashboard will be embedded with the correct parameter values.

### Class Actions (Unity Catalog functions)

Beyond linked datasets (tables, views, or metric views), an entity type can expose
**actions** — [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) functions that operate on a single entity and can be
run from the Graph Explorer or from an MCP client.

1. Go to **Ontology** → **Entities** and select an entity type
2. Open the **Behaviour** tab and find the **Functions** section
3. Click **Add** to open the function picker, then choose a catalog and schema
4. Pick a function and type a **description** — the description is what the LLM
   and the end user see, so make it explicit about what the action does
5. Click **Apply** (writes into the session; publish the domain to persist)

> **One-parameter contract**: the selected Unity Catalog function must accept
> **exactly one parameter — the ID of the entity to act on**. OntoBricks passes
> the entity's local ID (extracted from its URI) automatically at invocation
> time. Functions with a different number of parameters are shown greyed out in
> the picker and cannot be selected.

Table-valued functions (`RETURNS TABLE`) are executed as
`SELECT * FROM fn('<id>')` and their rows are rendered as a table; scalar
functions are executed as `SELECT fn('<id>') AS result` and their value is shown
as a single result.

In the Graph Explorer, actions appear both in the entity details panel and in
the node right-click menu. Only functions declared on the entity's ontology
class can be invoked — the server rejects anything else, so the ontology acts as
the allow-list.

### Virtual Attributes (computed on demand)

A **virtual attribute** is an attribute nobody maps. Instead of coming from a
column, it is computed by a Unity Catalog function from the entity's ID, at the
moment someone asks for it. Use one for a value that is a *function of* the
entity rather than a fact stored about it: a live risk score, a current
inventory position, a distance to the nearest depot.

The difference from an action is what it looks like, not what it runs. An action
is a verb the user clicks; a virtual attribute is shown on the entity like any
other attribute, next to the mapped ones.

1. Go to **Ontology** → **Entities** and select an entity type
2. Open the **Attrs.** tab and find the **Virtual attributes** section, below the mapped attributes
3. Click **Add** to open the function picker, then choose a catalog and schema
4. Pick a function — the picker shows what it returns
5. Fill in the **description** and, optionally, a display **label** per attribute
6. Click **Apply** (writes into the session; publish the domain to persist)

Picking a function creates **one virtual attribute per returned column**, named
after the column and read from `information_schema`. A scalar function creates
exactly one, named after the function. The same one-parameter contract as
actions applies: the function must take exactly the entity's ID, and functions
with any other signature are greyed out.

If a derived name is already used by a mapped or virtual attribute of the class,
it is suffixed (`score` → `score_2`) and the UI tells you — the Graph Explorer
and MCP render both families in one list, so the collision has to be settled
here. Removal works per function, not per attribute: the attributes are the
function's signature, so dropping one alone would make the column-to-attribute
mapping ambiguous.

In the Graph Explorer, virtual attributes get their own section under
**Attributes**, listed but empty, with a **Compute** button per function, a
**Compute all** when there are several, and a **Compute virtual attributes**
entry in the node right-click menu. Values stay cached for the page's lifetime
so revisiting a node costs nothing; **Recompute** is the refresh. A function
that fails reports its error inline and leaves the other functions' values
alone.

> **Not queryable.** Because a virtual attribute is never materialised, it takes
> no part in mappings, R2RML, the build, SHACL or data-quality checks — and it
> cannot be selected or filtered in SPARQL, GraphQL or a cohort. That is the
> trade for a value that is always current. Use a mapped attribute when you need
> to query it.

### Inference Rules on an Entity (IF-THEN)

An entity type can also expose **inference rules**: IF-THEN rules from
**Ontology → Business Rules → IF-THEN** that a user can trigger on a single entity
from the Graph Explorer. Unlike functions and jobs, a rule **writes to the
graph**: the triples it infers for that entity are materialised.

1. Go to **Ontology** → **Entities** and select an entity type
2. Open the **Behaviour** tab and find the **Inference rules (IF-THEN)** section
3. Click **Add** — the picker lists the rules that use this class or one of its
   parents
4. Click **Apply** (writes into the session; publish the domain to persist)

In the Graph Explorer the rules appear in the **Behaviour** section of the
entity details panel and the node right-click menu, together with class
functions, jobs, and **Simulate from here**. Running a rule requires the
Builder role on the domain and asks for confirmation first.

### Entity Panel Tabs (Ontology Studio)

Selecting an entity in the Studio opens its panel on the right, grouped by what
each section does:

| Tab | Contains |
|-----|----------|
| **General** | Name, label, icon, description, group |
| **Attrs.** | Mapped attributes (data properties) with their allowed values, then **Virtual attributes** (computed when viewed) |
| **Model** | Inherits from, inherited relationships, equivalent to, disjoint with, bridges to other domains |
| **Behaviour** | What the Knowledge Graph can run on one entity, each section tagged with its effect: **Functions** (return a result), **Jobs** (run in background), **Inference rules (IF-THEN)** (write to the graph) |
| **Links** | Dashboard and datasets |

Every section inside a tab has the same layout:

- a header with the section icon and title, a count of its items, an effect
  chip where relevant, and a **+ Add** button on the right (a small menu on
  **Mapped attributes**: *From data assets* or *Manually*; **Change** on
  Dashboard and Dataset once one is linked);
- a one-line explanation, with the longer help behind the ⓘ button;
- one row per item (icon, name, kind, full name, remove button), or a dashed
  empty state with a direct "Add …" link.

Descriptions on functions, jobs, virtual attributes and the dataset are always
editable in place: the field shows its border only when hovered or focused.
**Equivalent to** and **Disjoint with** show the chosen entities as chips;
pick another entity from **+ Add entity…** and click a chip's × to remove it.

Right-clicking an entity on the Studio map offers a shortcut to each tab.

### Option C: AI-Powered Wizard

Click **Generate** in the sidebar to generate an ontology automatically from
your database schema using an LLM. The Wizard is a resumable three-step
process — you can navigate away and come back at any point, and every step
in progress survives a page reload:

1. **Configure & Detect** — choose which **catalog/schema** metadata to
   include, (optionally) select uploaded **Documents**, write custom
   **Guidelines** or pick a **Quick Template**, then click **Detect
   Entities**. Detection only proposes entities — relationships and
   attributes are inferred later, after review. This runs as a background
   task; the progress overlay shows each detected entity as it arrives, and
   you can navigate to another section while it runs.
2. **Review Entities** — once detection finishes, review every candidate
   entity before anything touches your ontology. Entities already in your
   ontology are shown as compact, locked Entity cards in a responsive grid
   (their identity can't be changed here). New candidates use a responsive
   one-, two-, or three-column grid and are **included by default**; for
   each one you can edit the entity label, description, evidence, and
   add/remove alternate labels, or exclude/remove it outright. You can also
   add an entity manually. Every edit saves immediately (no separate
   "save" step) with optimistic-concurrency conflict detection — if the
   draft changed elsewhere, you're notified and the latest version is
   reloaded rather than silently overwritten. **Continue** stays disabled
   until at least one entity (locked or included candidate) remains. The
   **Discard Draft & Start Over** and **Continue to Complete** actions sit
   beside the 1–2–3 process indicator at the top of the review. Use
   **Discard Draft** to abandon the review and start over.
3. **Complete** — click **Continue to Complete** to infer relations,
   attributes, and axioms (in that strict order) and merge everything into
   your ontology. Inverse pairs that mean the same thing (for example
   `handles` and `handled` between the same two entities) are collapsed to
   the active-voice direction. Each sub-step is checkpointed, so if one
   step fails or
   the task is interrupted, **Retry** resumes from the first incomplete
   step rather than starting over. The merge is append-only — it never
   renames or deletes anything already in your ontology.

If your data sources, documents, or ontology change after detection, a
banner flags the draft as stale and offers a one-click **Re-detect**.

Generation uses the LLM saved in **Context → Configuration → AI** (an executable
Unity [AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/) model service or a legacy [Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/) endpoint). With
**No LLM** selected, **Detect Entities** stays visible but unavailable.

#### Documents (PDF and other formats)

Documents uploaded under **Context → Documents** feed the Wizard. Files are
parsed once at upload using the Databricks `ai_parse_document` function (called
inline with the uploaded bytes as base64), which runs on your configured **SQL
warehouse** — so a warehouse must be configured. No Volume access grant is
required. The Wizard then reads the stored parsed text; documents that could not
be parsed (e.g. no warehouse at upload time) stay in a failed state and are
skipped, so generation uses metadata, guidelines, and the successfully parsed
documents only.

#### Quick Templates

The Wizard provides predefined guideline templates for common domains (CRM, E-Commerce, IoT, Healthcare, Energy, etc.). Click a template button to pre-fill the guidelines textarea.

Templates are defined in `src/shared/config/constants.py` under `WIZARD_TEMPLATES` and served to the frontend via the `GET /ontology/wizard/templates` endpoint. To add a new template, add an entry to the dictionary:

```python
WIZARD_TEMPLATES = {
    "my_domain": {
        "label": "My Domain",
        "icon": "star",            # Bootstrap Icons name (without "bi-")
        "guidelines": "Generate an ontology for ...",
    },
    # ... existing templates
}
```

The button will appear automatically in the Wizard UI — no HTML changes needed.

### AI Assistant (Studio)

The floating assistant on **Ontology → Studio** uses the same saved domain
LLM as the Wizard. Open it, type a request (for example “Show me all
relationships”), and the agent reads or edits the in-session ontology.

It does **not** pick a model of its own. Select and save an AI Gateway model
service or Model Serving endpoint in **Context → Configuration → AI** first. With
**No LLM**, the assistant stays visible but unavailable.

### Option D: Import Industry-Standard Ontologies

Click **Import** in the sidebar to load ontologies from files or industry standards:

- **OWL**: Import an OWL file from your local machine or Unity Catalog
- **RDFS**: Import an RDFS schema file
- **FIBO**: Import the Financial Industry Business Ontology (EDM Council) — select domains such as Foundations, Business Entities, Securities, etc.
- **CDISC**: Import Clinical Data Interchange Standards (PhUSE) — select SDTM, CDASH, SEND, or ADaM modules
- **IOF**: Import the Industrial Ontologies Foundry (OAGi) — select Core, Maintenance, or Supply Chain domains for digital manufacturing ontologies

Industry-standard modules are fetched directly from their official servers/repositories and merged automatically. The Core/Foundation module is always included when selecting domain-specific modules.

### Preview OWL Output

Open **Ontology → General** and switch to the **OWL** tab to preview the generated OWL in Turtle format (default). Use **Copy**, **Download** or **Regenerate** from that tab to get the same OWL. The format picker next to **Download** switches the preview between **Turtle (.ttl)** and W3C [JSON-LD](https://www.w3.org/TR/json-ld11/) (**JSON-LD (.jsonld)**); **Copy** and **Download** use the format displayed. Switching to JSON-LD first re-syncs the ontology with the current design. The Export menu (local file, Unity Catalog) always exports Turtle. REST clients and MCP can request the same document as JSON-LD via `format=json-ld` on `GET /api/v1/domain/ontology` or `GET /export-owl`.

### Save Your Ontology

- **Validate**: Click to check for issues
- **Save**: Write the context to the Lakebase registry
- **Load**: Load an existing context (opens **Context → Home**)

---

## Step 2: Map Data Assets (Context → Setup → Initialize)

Open **Context** in the navigation bar, then open **Initialize** in the **Setup**
sidebar group. Mapping is part of the Initialize page, whose tabs are
**Informations** | **Mapping** (canvas) | **Status** (tree) | **Runs** | **Overrides**.
The mapping summary (the former *Mapping → Informations* page) is appended to the
**Informations** tab, and the Data Assets / Ontology prerequisites are small lines under
**Mapping** in its *Readiness Status* card. Legacy `/mapping/`, `section=design`, `section=information` and
Manual URLs redirect to the matching Initialize tab.

> **Note**: You must have an ontology loaded before creating mappings. The "Ontology" indicator in the navbar should show a green checkmark.

Users with an **Editor** or **Builder** role on the current domain can browse
[Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) and import, update, or remove data sources. `CAN_MANAGE` is only
required for shared application configuration such as [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) selection.

### Mapping Studio

The mapping workspace lives on the **Initialize** page:

- **Informations**: the graph status panels (Readiness Status lists the Data Assets and Ontology loaded), followed by the mapping summary: overview metrics, completion gauges for Entities, Attributes, and Relationships, mapping status, and detailed entity / relationship breakdown.
- **Mapping**: Interactive force-directed graph of your ontology with color-coded mapping status.
- **Status**: Category-grouped tree view of entities and relationships with Expand All / Collapse All.

Mapping and Status share the same bottom mapping panel, which sticks to the bottom of the card. The page keeps a fixed height and each pane scrolls inside it (on phones the panes flow normally). On the **Mapping** and **Status** tabs only, a toolbar above the tabs content offers **Unmap all**, **Auto-Map**, **Import** (import an R2RML `.ttl` / `.rdf` file), **Export** (export R2RML mapping), and **Discuss**.

- **Green nodes**: Fully assigned entities (all attributes mapped)
- **Orange nodes**: Partially assigned entities (some attributes missing)
- **Red nodes**: Unassigned entities

**Jump to concept** in the canvas toolbar finds an entity or relationship by label, name or IRI. Pick a suggestion, or type part of the name and press Enter: the canvas is centred on the best match and its mapping panel opens.

#### Mapping Entities

1. Click on any entity node in the graph to open the mapping panel
2. The panel has three tabs:
   - **Wizard**: AI-powered SQL generation using the domain LLM from **Context → Configuration → AI** and table metadata
   - **SQL**: Direct SQL editing
    - **Mapping**: Interactive column-mapping grid with data preview
3. For **already-assigned** entities, the preview query runs automatically on first access. Switching away and back reuses the preview while the entity SQL and row limit remain unchanged; use **Refresh** to run it again explicitly.
4. For **new** entities, the Wizard tab opens by default — describe your data and click **Generate** to create SQL
5. In the **Mapping** tab:
   - Click column headers to assign them as ID, Label, or specific attributes
   - Use the **Limit** input to control how many preview rows are shown
   - Click **Refresh** to re-run the query with the current limit
6. Click **Apply** in the panel footer (writes into the session; publish the domain to persist)

> **Note**: The SQL query is stored without a `LIMIT` clause. The preview limit only affects the grid display and is not part of the applied mapping.
> Clicking the empty canvas closes an unchanged mapping panel without saving or refreshing the designer.

**Example SQL Query:**
```sql
SELECT person_id, name, email, salary
FROM main.default.person
```

#### Mapping Relationships

1. Click on any relationship line in the graph
2. The same panel opens with Wizard, SQL, and Mapping tabs
3. Assign **Source ID** and **Target ID** columns from query results
4. Click **Apply**

#### Writing SQL Queries for Relationships

Your SQL query should return columns identifying source and target entities.

**Example 1: Simple Foreign Key**
```sql
SELECT person_id, department_id 
FROM main.default.person
WHERE department_id IS NOT NULL
```

**Example 2: Join/Bridge Table**
```sql
SELECT pd.person_id, pd.department_id
FROM main.default.person_department pd
```

**Example 3: Self-referential Relationship**
```sql
SELECT person1_id as source_id, person2_id as target_id
FROM main.default.person_collaboration
```

### Status tab

Open the **Status** tab of **Context → Setup → Initialize** for a tree-based view of all entities and relationships organized by mapping status. Mapping and Status share the same bottom mapping pane — clicking an item opens the Wizard / SQL / Mapping tabs there.

#### Excluding and Including Attributes

By default every ontology attribute is **included** in the mapping. The **Status** tab of the bottom panel shows an attributes table where each row has a checkbox:

- **Checked (✓)** — attribute is included; it must be assigned to a SQL column and will be emitted in the R2RML export.
- **Unchecked** — attribute is excluded; it is shown with strikethrough, skipped in gap reporting, never mapped by Auto-Map, and not emitted in the R2RML export.

To exclude attributes:

1. Open an entity panel (click a node on the canvas).
2. Select the **Status** tab.
3. Uncheck any attributes you do not want to map.
4. Click **Apply** — exclusions are written into the session immediately.

Two bulk-action buttons are available at the top of the attributes table:

- **Exclude all / Include all** — toggles all attributes at once. When all attributes are currently included the button reads *Exclude all*; once any are excluded it switches to *Include all* so you can restore them in one click.
- **Exclude unmapped** — excludes only attributes that have no column assignment yet, leaving already-mapped attributes untouched.

> **Tip:** Exclusions survive an Unmap / re-map cycle. If you right-click an entity and choose **Unmap**, the SQL and column assignments are cleared but the attribute checkboxes stay as you left them. Auto-Map also respects exclusions — it will never map or re-include an excluded attribute.

**Effect on the canvas:** An entity node is green only when every *included* attribute has a column assigned. Excluded attributes do not count towards the orange "attributes missing" indicator.

**Effect on the Auto-Map KPI page:** The Attribute gauge and tile count only included attributes. If you have 14 attributes and exclude 1, the tile shows `13 / 13` (100%) rather than `13 / 14`.

### Virtual entities

A **virtual entity** is a reference to an entity of another context, created with the **Virtual** mode of *Add Entity* (right-click on the canvas) in Ontology → Studio. It keeps its source URI and is **mapped in its source context**, not here. Use it to reuse an entity that already lives elsewhere instead of duplicating it. Relationships to and from it are created and mapped in this context, so the two graphs share the same instance IRIs.

**In Ontology → Studio**

- The node carries a **↗** badge. Its panel is fully read-only: a green *Virtual entity* notice names the source context and every field is frozen. The API refuses to update it, and the automatic icon assignment skips it.
- **Model → Bridges** shows an automatic, read-only bridge row *Mapped in \<context\>* (badge *auto*) with an **Unlink** button. This bridge is derived from the entity when it is read and is never stored. If you add a manual bridge to the same entity of the same context, the manual one wins: the derived row is then hidden in the panel, and the Explorer, MCP and the classes API use the manual bridge only.
- **Unlink** turns the entity back into a local class, which you can then map and edit here. Its origin (`importedFrom`) is kept.
- **Inherited bridges.** The bridges the source context authored on that entity (for example `Customer` → `Contract` in Finance) also appear on the virtual entity, in the Explorer right-click menu, the entity panel, the classes API and MCP. They are read from the source context's **latest published version**, so publish the source after changing its bridges. They are not stored here, keep the label authored in the source, and a manual bridge to the same target wins. Bridges that point back to this context are left out. In the Explorer, clicking a bridge jumps to the target entity and shows it on the canvas directly.

**In Context → Setup → Initialize → Mapping / Status**

- It is shown **green** with a **↗** badge, and listed under **Mapped** in the Status tab with a *Virtual* badge.
- Clicking it opens a panel that reads *Virtual entity: mapped in \<context\>. Nothing to map here.* Right-click offers no Auto-Map, Unmap or Exclude. **Unlink to map it here** turns it into a local entity, which you can then map like any other. Saving an entity mapping for a virtual entity is refused.
- Its **relationships are mapped here**, as usual: when the virtual entity is the source or target of a relationship, the relationship panel marks that end *Virtual: no table here, \<context\> holds the entities.* Only the relationship SQL and its two ID columns are needed. The ID of the virtual end is read as-is from a column of the local table (usually a foreign key such as `customer_id`), and the IRI is minted in the source context's namespace (`{source instance base}{segment}/{id}`).
- **Auto-Map** never maps the virtual entity itself, but it does map relationships that touch it, from the local table's foreign key. When no column of the local table can hold the virtual entity's ID, the agent skips that relationship; map it by hand.
- Diagnostics report a relationship endpoint that is virtual as **ok** (*Virtual entity 'X' (mapped in …)*), not as a missing mapping.
- Diagnostics also check the **snapshot** of each virtual entity. If the source context now mints its instances under another base URI or segment, or the source entity no longer exists, or the source context cannot be read, the entity is listed as a **warning** in the entity results. Import the entity again in **Virtual** mode to refresh the snapshot.
- **Explorer retrieves the attributes automatically.** Selecting a virtual node reads its attributes from the source context and shows them in the Attributes section (the button stays as **Refresh from \<context\>**, and as the retry after a failure; a failed automatic read is not retried by itself). Prepare also links the referenced entities of every source context in a read-only **`…_virtual` view** (a *Linking virtual entities* step): the literal attributes of the instances typed with a referenced class, read live from the source's data and overrides, nothing copied. That view is part of the **`…_graph`** and **`…_asserted`** views, so the Explorer and the **business rules** (IF-THEN and SPARQL CONSTRUCT) see real and virtual attributes alike. The Explorer reads the attributes from the linked view first and falls back to the source context when it does not exist yet. A source that was never prepared, or cannot be read, is left out without failing Prepare. Because the view is live, a change in the source shows up at the next read, without re-running Prepare; a change of the source's version does require a re-Prepare. **Business rules read virtual entities but never write their type or attributes.** In the IF-THEN editor a virtual entity's attributes can be used in conditions, but a virtual entity or one of its attributes is never offered as the target of an assignment; the validation refuses a rule whose THEN part (or SPARQL CONSTRUCT / DELETE template) asserts or removes the membership or an attribute of a virtual entity, and at run time any such inferred or removed triple is discarded. **Relationships are the exception**: a rule may link or unlink a virtual entity (for example `owns(?x, ?z)` with `?x` a virtual `Customer`), because the relationship is mapped and stored in this context and the source context never sees it. Relations are included in `…_virtual` when both ends are virtual entities of the same source context; a relation between virtual entities of two different source contexts is not linked yet.
- The R2RML output has no entity mapping for a virtual entity; its relationship mappings are kept. The build adds a type and a label triple for the entity, minted in the source namespace (never under this context's Base URI).

**In Graph → Explorer**

- In Ontology → Studio, a virtual entity shows **all of its source content read-only** (disabled): the attributes, virtual attributes, Model (parent, description, disjoint and equivalent constraints), Behaviour (functions, jobs, rules, dataset, dashboard) and Links (bridges). The panel reads the source class from the version the entity is pinned to (the version it was imported from, never the latest) each time it opens; nothing is copied or stored here, so this context's runtime (Explorer, inference, MCP) is unchanged. If the source cannot be read, the panel shows the local copy with a warning. A local entity that inherits from a virtual entity lists the source attributes of that parent under **Inherited attributes**, and its inherited relationships, as for any parent. At build time this context's graph gets only a type and a label for the entity (read from the inactive local mapping when there is one), under the **source IRI**, so it is searchable here and shares the node of its relationships; its attributes stay in the source context. Its Entity Info shows the owning context in the **Domain** row, and the **Attributes** section fills in automatically when the node is selected. The values are read from that context's graph, at its highest PUBLISHED version (or its latest draft when no version is published). The read is read-only: nothing is copied or stored here, and the values are kept for the page; **Refresh from \<context\>** reads them again. The Explorer stays on the context you have open.
- To go to the owning context, use either the **Context** section of the Explorer's side panel (it shows the pinned **Version** and an **Open \<context\> v\<version\>** button) or right-click the virtual entity and choose **Open in \<context\> v\<version\>**. Either way, that exact version of the context is loaded and the Graph Viewer opens on the entity.
- Both actions need at least the **Viewer** role on the source context.

**Limitations**

- The source context has no *referenced by* view: it does not list the contexts that reference its entities.
- Referenced instances carry no `rdf:type` triple in this context's graph, so they do not count in type statistics and are not targeted by SHACL shapes on their class. Relationships and the bridge still work, because they match the instance IRI path (`{segment}/{id}`).
- The snapshot of the source (its instance base and segment) is frozen when the entity is linked. If the source context later changes its base URI or instance IRI scope, Diagnostics warns about it; import the entity again in **Virtual** mode to refresh the snapshot.

### Auto-Map (Modal)

Open **Auto-Map** from the Mapping / Status toolbar (or from the Informations tab when mappings are not ready) to batch-assign all unmapped entities and relationships:

1. The dialog shows counts of unassigned entities and relationships, including how many are excluded (`· N excl.`).
2. If tables or columns are missing `COMMENT` descriptions, a **metadata quality warning** is displayed with a collapsible list and a link to the Context → Metadata → Unity Catalog editor. Poor descriptions reduce LLM mapping accuracy.
3. Click **Start Auto-Map** to launch an asynchronous task. Loaded **Unity Catalog metric views** are mapped with metric-aware SQL (dimensions projected, measures wrapped in `MEASURE()`, `GROUP BY` the dimensions — never `SELECT *`).
4. Progress is tracked with a progress bar — you can navigate away and return later; deep-link `/dtwin/?open=automap` reopens the dialog.
5. Results are displayed in a report table showing success/failure per item.

**Live agent activity**: while the run is in progress, expand **Agent activity log** in the progress overlay to watch the agent work item by item — which tool it called, what it got back, and how long each step took. The log refreshes roughly every 1.5 seconds and keeps growing until the run ends, so a long auto-map is no longer a silent progress bar.

**Live results in Mapping and Status**: click **Run in background** to close the dialog, then open **Context → Setup → Initialize** (Mapping / Status tabs) while the run continues — other Graph sections stay locked until Auto-Map finishes. Each entity or relationship turns green (fully mapped) or yellow/orange (mapped, some attributes have no column — shown as **Partial** in Status) as soon as the agent submits it, and briefly pulses so you can follow progress step by step. Zoom, pan and collapsed Status groups are kept. Items from a chunk that fails go back to *Not mapped*, and the final server state is reloaded when the run ends. Mapping edits are not saved while Auto-Map runs, because the run's final save would overwrite them.

**Cancelling a run**: **Cancel** stops the agent at the next item boundary instead of at the end of the batch. Everything already mapped is kept, and the run is recorded as cancelled.

**Execution report in the Audit Trail**: every auto-map run — completed, failed, or cancelled — writes an **Auto-mapping agent run** entry on the **Mapping** tab of **Context → Governance → Audit trail**, with the status, the entity/relationship counts, the duration, and the full ordered step list the overlay showed live. Like the individual mapping change entries, it appears once the domain version has been saved to the registry.

**Re-Assign Missing Attributes**: If some entities are assigned but have incomplete attribute mappings, a third card appears showing the count and a **Re-Assign Missing Attributes** button. This re-runs auto-mapping only for those specific entities to fill in the missing *included* attribute mappings (excluded attributes are ignored).

### Validate Your Mappings

Mapping validation checks:
- All ontology classes have entity mappings
- All object properties have relationship mappings
- All *included* attributes of mapped entities are assigned to columns (excluded attributes are ignored)
- No missing or incomplete mappings

A green checkmark appears in the navbar when all mappings are complete.

### Mapping Diagnostics

**Diagnostics** opens as a modal from Context → Setup → Initialize when mappings are not
ready. It lists only failed or warning checks. Entities and relationships
whose queries return rows are not treated as failures; the row count stays on
the item as information. Excluded (unmapped) attributes and relationship ID
columns are skipped — they do not raise a missing-column issue. Spark
implicit aliases such as ``obj_id s`` are treated as column ``s``.

**Open in Studio** on an entity or relationship closes the dialog and shows that
item on Context → Setup → Initialize → **Mapping**: the canvas is centred on it and
its mapping panel is open, ready to fix.

### Source Schema Drift

A mapping can be perfectly well-formed and still be broken by a change made
outside OntoBricks — a column renamed or dropped in the source table. The Mapping
designer checks for this when it loads and flags it in three places:

- A **⚠** marker on affected entity nodes in the canvas; hover to see which
  columns are missing.
- A warning banner at the top of the entity or relationship panel, listing the
  bound columns that no longer exist upstream.
- A **drifted** badge and a `schema drift` row in **Diagnostics**, next to the
  existing checks.

These are advisory warnings, not errors: nothing about your mapping is invalid,
the upstream table moved. Fix them by remapping the attribute to its new column
or restoring the column in the source table.

Drift is only reported when the bound columns come straight from a table — a
mapping whose SQL has an explicit `SELECT` list is validated against that
projection instead, since its aliases are expected to differ from the table's
own column names. Tables the app cannot read (missing, or no `SELECT` grant) are
skipped rather than reported as fully dropped; the Diagnostics permission section
covers those.

### R2RML Output

Open **Context → Setup → Initialize → Mapping** (or **Status**) and click **Export** in the toolbar to download the generated R2RML in Turtle format. **Import** (same toolbar) loads an R2RML `.ttl` / `.rdf` file back into the mappings.

---

## Step 3: Graph (Sync & Explore)

Navigate to the **Graph** page by clicking **Graph** in the navigation bar (URL: `/dtwin`).

> **Note**: You need both Ontology and Mapping loaded (green checkmarks in navbar). The Sync page shows a readiness status and disables actions until both are ready.

### Build (Sidebar)

Click **Build** in the sidebar to manage your triple store:

- **Readiness Status**: Shows whether Ontology and mappings (including attribute mappings) are all complete
- **Synchronize**: Generates all triples from your mappings and writes them to the Delta view in [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) and to the configured Graph DB engine ([Lakebase Postgres](https://docs.databricks.com/aws/en/oltp/))
- **Last Updated**: When the table contains data, the status area displays the last modification date and time (for Delta from Unity Catalog metadata; for Lakebase from the Postgres `count_triples` + table metadata)

**Storage kind (Lakehouse domains).** On a Lakehouse domain the page names the kind of object `…_data` is, because the two [materialization modes](#materialization-modes-lakehouse) produce objects with the same name and very different behaviour. Next to the target FQN a badge reads either **TABLE · materialized copy** or **VIEW · no data copy**, and the page's subtitle, the note under the FQN, and the status card title all follow the same mode:

| | `Materialized Graph` | `Virtual Graph (no copy)` |
|---|---|---|
| Badge | **TABLE · materialized copy** | **VIEW · no data copy** |
| What Build does | Copies the gateway output into the Delta table | Refreshes the gateway definition; copies nothing |
| Triple count shown | Row count of a search-cache property companion (approximate, see below) | Row count of a search-cache property companion (approximate, see below) |
| Freshness | Point-in-time snapshot — rebuild to refresh | Always reflects current source data |

In both modes `…_overrides` stays a Delta table, so edits, reasoning and cohort writes are unaffected.

**Where the triple count comes from.** The status card and the header badge read the row count of a search-cache property companion in both modes (`_asserted_props` for the mapped `…_data` relation, `_props` for the full graph), so the page never re-runs the mapping SQL. The number approximates the build total: the companions keep only triples whose subject has an `rdf:type`, and they are stale while the cache is being rebuilt. If the relation has rows but the companion count is missing or cannot be read (for example the Search cache is off or has not been built yet), the card reads **count not available — refresh the search cache** instead of a number, and the badge reads **Triples loaded**. **Refresh cache** rebuilds the companions.

**Cache tab.** The Build page has a **Cache** tab (after Overrides) for Search cache. It shows whether the cache is **On** or **Off**, the state (**Ready** or **Refresh required**), **Cache updated** (last companion rebuild, or the Build that first created them), a strip with the triple count of the **Overridden Graph** (mapped data + user edits + derived triples), of the **Original Graph** (mapped data + user edits only, the graph the Explorer shows as *Original Graph*) and of the derived triples (split into Reasoning, Cohorts and Communities). Below it, one row per companion family (adjacency out/in, properties, entity search) with its table, status and row count in an **Overridden Graph** column group and an **Original Graph** column group. Use **Activate / deactivate** to open Context Settings → Search cache, and **Refresh cache** (also in the Build page ⋮ menu) to rebuild the companions. Neo4j domains show a notice instead.

**Objects tab.** The **Objects** tab of **Context → Publication Workflow** (next to **Workflow**) lists the physical objects the current context version built in its graph backend: Postgres tables and views plus Unity Catalog sync registrations for Lakebase, Unity Catalog views and tables for the Lakehouse (Delta), the graph and its node/edge counts for Neo4j, and the analytics job output for the version. Everyone with access to the context can read the list. Only app **admins** see the **Drop** buttons and **Delete all** (the drop endpoints are admin-only on the server too). The list is grouped **by usage** by default (Graph data, Inferred, Search cache, Simulations, Analytics, with the same names as the Cache tab) or **by source** with the toggle at the top right (Lakebase (Postgres), Unity Catalog or Neo4j; the analytics output tables are Unity Catalog tables, so they are listed in the Unity Catalog group, last). Within a group, views come before tables and Lakeflow registrations before their source. The workspace-wide lists stay available in Settings → Lakebase / Lakehouse / Neo4j → Objects.

**Overrides tab.** The Build page has an **Overrides** tab next to Build and Runs. It breaks down the derived override rows (materialized inferred triples) by origin:

| Category | What it counts |
|----------|----------------|
| Reasoning | Facts produced by reasoning rules |
| Cohorts | Cohort membership and cohort metadata written by cohort runs |
| Communities | Community membership and cluster metadata written by community runs |

Each row shows **Triples**, **Entities** (distinct subjects) and **Groups** (distinct cohorts or communities; not applicable to Reasoning). The total equals the Overview "Inferred triples" figure. The tab reloads each time it is opened; **Refresh** reloads it on demand. Until the first Build (or the first edit) creates the overrides table, the tab shows the empty state instead of an error. Neo4j domains show a notice instead, because the breakdown is not implemented for that backend yet.

**Explorer index snapshot.** Build materialises `_adj_out` / `_adj_in` for
entity expansion, `_entity_search` (union) and `_entity_search_asserted` for
Preview, and `_props` for the final expansion payload fetch. The **Refresh cache**
action refreshes those companions from the same graph snapshot.
Preview with **Inferred** disabled uses `_entity_search_asserted` instead of
the union search snapshot. On Lakehouse domains, this action always uses
the configured **Build [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/)**; the optional Lakehouse/RT warehouse is
used only for graph reads and cannot execute the required table DDL. Freshness
depends on backend and mode:

| Backend / mode | What Build builds | What **Refresh cache** does | When new source rows appear in traversal |
|----------------|-------------------|---------------------------------|------------------------------------------|
| Lakehouse — `table` mode | CTAS into `_adj_out` / `_adj_in` from `_graph` (itself a snapshot) | Reindexes from the *existing* `_data` snapshot — does **not** ingest new source rows | After the next full **Build** |
| Lakehouse — `view` mode | Same adjacency CTAS from `_graph` (itself a live pass-through over source tables) | Reruns adjacency CTAS from live `_graph`; captures current source data at refresh time, but adjacency tables are still a snapshot — traversal does **not** update automatically | After the next **Refresh cache** or Build |
| Lakebase | Postgres adjacency tables rebuilt from the reader-facing union view | Reindexes from the current reader-facing union view; no stale `_data` snapshot to overcome — captures the live Postgres graph state at refresh time | After the next Refresh cache or Build (traversal uses the adjacency snapshot; union view is not queried directly for hops) |
| Neo4j | *(no adjacency tables — native Bolt traversal)* | Not available | N/A |

> **Delta consistency note:** Lakehouse refresh/build replaces `_adj_out`,
> `_adj_in`, `_entity_search`, and `_props` sequentially, not as a single cross-table
> atomic swap. If a read must see both directions from the same instant, avoid
> reading while Build/Refresh is running and read after completion.
>
> **Note (Lakehouse `table` mode):** between two full Builds, Explorer expansion
> (adjacency-driven) and a raw SPARQL scan of `_graph` can show different
> results.  Expansion sees the adjacency snapshot; SPARQL includes `_overrides`
> rows not yet reflected in the adjacency tables.  A full **Build** reconciles
> both.  **Refresh serve** (Context Backend) rebuilds the hop indexes and
> search cache of a published version — useful after reasoning or cohort runs
> that add edges.

### Runs (Build / Analytics tabs)

Run history is no longer a separate Graph sidebar item. Each producer owns its history:

- **Context → Setup → Initialize → Runs** — one row per synchronize (`Initialize`) run: ID, date & time, version, status, triple count, and a **Details** button. Newest first; every version of the domain, no filter.
- **Intelligence → Discovery → Analytics → Runs** — one row per analysis launched from the Analytics tab, with 11 columns: Date & Time, Scope, Version, Status, Nodes, Edges, Components, Avg Degree, Density, Duration, and **Details**. **Scope** shows the entity type(s) the run was filtered to, or *All types*. **Version** is shown per row because rows from different domain versions interleave. A **failed** run shows a red **Failed** badge and dashes in its metric columns instead of the zeros it stored internally.

Click **Details** on an analytics row to open a modal with the full scope (entity-type local names plus their raw URIs), the graph metrics, the run duration, the background task ID, and any error text if the run failed. The **Refresh** button on each Runs tab reloads that table only.

> **Every domain at once.** These tabs are scoped to the domain you have loaded. From **Settings → Automation → Runs** (admin only) an admin sees build, analytics, community, pattern and simulation history across **every** context in the registry, with a **Context** column, a **Context** filter that defaults to *All contexts*, and page controls (25 / 50 / 100 rows). Both surfaces read the same registry tables, so a run shows up in both.

**Community runs** and **Pattern runs** (Settings → Automation → Runs) list every Detect run on the Community and Patterns pages: one row per run that finished, **completed** or **failed**, newest first. Each row shows the scope (entity type or anchor type), the version, the status, the node and community counts (or anchors and patterns for Patterns), and the duration. **Details** opens the parameters, the counts, the error text if the run failed, and a link to the Databricks job run. Materialize and Save are not listed.

### Data Quality (Sidebar)

Click **Data Quality** in the sidebar to run SHACL-based quality checks against the triple store:

- Quality checks run **asynchronously** as a background task with progress tracking
- You can navigate away and return — the task resumes from where it left off
- Validates cardinality, value constraints, property characteristics, and global rules
- Shows pass/fail results with violation details
- Displays the generated SQL for each check

### Explorer (Sidebar)

Click **Explorer** in the sidebar to explore triples as an interactive sigma.js WebGL-powered graph. Triple store data is **automatically loaded** when you navigate to this section:

While Explorer searches, expands, reloads, or renders graph data, a centered
canvas overlay hides the previous graph, blocks interaction, and names the
current step. For searches with multiple matches, the overlay closes while you
select seed entities and returns after you choose **Explore selected**.

**Main Graph Area (left):**
- **Nodes**: Entities (colored by class type with emoji icons in labels)
- **Edges**: Relationships between entities
- **Labels**: Entity labels from rdfs:label or mapped label column
- **Hover**: Highlights the hovered entity and its neighbors; dims unrelated nodes
- **Click**: Selects an entity, locks the highlight, and zooms so the entity and its neighbors fit on the canvas (not a tight single-node zoom)
- **Zoom**: Scroll to zoom in/out
- **Pan**: Click and drag background
- **Fit to View**: Click the fullscreen button to fit all entities in view

**Grouping by type.** After **Explore selected**, neighbours that share a
type and a relationship fold into one `Type (N)` node, where `N` is the true
count in the graph. Click it to expand; **Show more** in Details loads the
next batch and **Collapse** (or a double-click on a member) folds it back.
**Per type**, next to **Max entities**, sets how many load per group
(default from **Settings → Global → Explorer entities per type**).
**View → Show all instances** draws every entity instead.

**Graph source.** The **Graph** dropdown in the Explorer header switches
the targeted view. A **ready** simulation is the live inferred knowledge
graph **UNION** the sandbox after-picture: simulated predicates overlay
live ones, and the rest of each entity (existing properties and relations)
stays visible. API, MCP and Explorer always read that overlay. Explorer
behaviour is otherwise unchanged (search, expand, hops, max entities).
Entity **Inference rules (IF-THEN)** run against the sandbox (not the live
graph) and write inferred triples there, so a rule such as attach-meter
can see extra contracts asserted by the scenario. Opening Explorer from a
scenario Results URI (or the Results **Explorer** button) lands on that
sandbox via ``?simulation=``. Use **Original Graph** to query the built
knowledge graph only. The same dropdown is on Query (SPARQL / GraphQL)
and Chat. Programmatic callers use ``GET /api/v1/simulations`` then pass
``simulation_id`` on ``/api/v1/digitaltwin/triples``, ``/triples/find``,
``/stats``, GraphQL, or SPARQL.

**Find & Filter:**
- **Find**: Search for entities by label or URI — matching entities and their neighbors are highlighted and the camera zooms to focus on results
- **Search**: one box that finds entities whose label or URI contains the text,
  and the instances of a class whose name, label or synonym equals it (see
  **Class names** below), with relationship depth control — rebuilds the graph
  with only matching triples
- **Advanced filters**: closed by default; restrict the search to one entity type
  or change the match type (contains by default; starts with, exact, ends with).
  Active filters stay listed under the closed section, with a **Reset** link
- **Class names**: a search value equal to an entity type's name, label or
  synonym (e.g. `Study`, `Clinical Study` or `Trial`, case-insensitive) also
  lists that type's instances, even when their labels are only IDs such as
  `ABC-301`

**Entity Details Panel (right):**
When you click on an entity in the graph, the right panel shows:
- **Entity Type**: The ontology class (e.g., Person, Department) with icon
- **Entity ID**: The unique identifier
- **Entity Label**: The display name
- **Mapped Attributes**: All attributes defined in the mapping with their values
- **Relationships**: All incoming and outgoing relationships with clickable entity links for navigation
- **Dashboard**: If a dashboard is assigned to this entity type, a "View Dashboard" button appears

**Dashboard Embedding:**
If an entity type has an assigned Databricks dashboard (configured in Ontology → Entities):
1. Click "View Dashboard" in the entity details panel
2. A modal opens with the embedded dashboard
3. Dashboard parameters are automatically populated from entity attributes
4. The dashboard displays data specific to the selected entity

**Note**: Empty entities (type URIs without data) are automatically filtered out.

**Right-click on a node (Expand neighbours):**

Right-click any entity node and pick **Expand neighbours (N hops)** to enrich the displayed graph in place — without re-running a full SPARQL query.

- The hop count follows the **Depth** slider in the right-pane filter panel (default `2`).
- The centered canvas overlay reports the expansion and rendering phases and blocks graph interaction until the update finishes.
- Newly added entities are merged with the existing graph, briefly ringed with a highlight, and the camera zooms to frame them.
- The same context menu still exposes **View Dashboard**, **Dataset preview**, **Behaviour** (functions, jobs, inference rules), **Bridges** and **Compute virtual attributes** when configured for the entity's class.

### SPARQL Playground

Open **Graph → Query → SPARQL** to run read-only SPARQL against the
current domain mapping. The editor starts with the ontology prefix and an
all-triples SELECT; the **Samples** menu also provides by-class, by-label, and
entity-type queries.

**Run** keeps you on the SPARQL tab and shows the result table. Use **CSV** to
download rows. Expand **Generated SQL** to inspect the warehouse query. When
the result projects `subject/predicate/object` (or `s/p/o`), **Show in
Explorer** loads those rows into the graph viewer.

The playground rejects SPARQL update verbs. The Spark translator currently
executes SELECT queries only; ASK, DESCRIBE, and CONSTRUCT are read-only but
return a validation error until that translator supports them.

For example, the default **All triples** sample uses the current ontology base
URI for `ont:` (shown here with the default base):

```sparql
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
PREFIX ont: <https://databricks-ontology.com/>

SELECT ?subject ?predicate ?object
WHERE {
  ?subject ?predicate ?object .
}
LIMIT 100
```

**Run** returns up to 100 rows with `subject`, `predicate`, and `object`
columns. For a non-empty result, **CSV** downloads those rows and **Show in
Explorer** is enabled because the projection is a complete triple. The
playground replaces the example `ont:` URI with the loaded domain's configured
base URI.

**Spark SPARQL support boundary (fail-closed):**

- The Spark translator accepts this subset only: `SELECT`/`SELECT *`, `DISTINCT`, `LIMIT`, basic graph patterns, `OPTIONAL` on supported patterns, string filters (`CONTAINS`, string equality, `STRSTARTS`, `STRENDS`), predicate `IN`, literal `BIND`, and the specialized relationship `UNION` pattern used by the Explorer relationship filter.
- Unsupported constructs are rejected with a validation error instead of being partially translated: `GROUP BY`, `HAVING`, `ORDER BY`, `OFFSET`, numeric or complex filters, property paths, subqueries, `MINUS`, `VALUES`, `SERVICE`, `GRAPH`, arbitrary `UNION`, and non-literal `BIND`.
- The local RDFLib execution path is not an equivalent fallback for Spark execution because it queries the mapping graph, not warehouse triples from your Databricks data.

**Data Clusters:**

The Graph Viewer **View** tab colours and collapses communities that were
materialized in **Intelligence → Discovery → Communities**. Explorer does not run
detection itself.

1. **Color by cluster**: Recolor nodes by their materialized community instead of by entity type.
2. **Collapse / Expand**: Collapse clusters into super-nodes that show the cluster size and member count. Click a collapsed cluster super-node to see its members in the detail panel. Expand individual clusters or all at once.

If the panel is empty, run Detect then Materialize under Intelligence. The
cluster list shows sizes and chips; click a chip to toggle collapse for that
cluster.

### Analytics (Intelligence → Discovery)

Operator how-to (when to run, how to read the Dashboard, Data Model Health,
Interpret): **[Intelligence → Analytics](intelligence.md#discovery--analytics)**.
The rest of this section is the chart and job reference.

Open **Intelligence → Discovery → Analytics** to compute and visualise centrality and structural metrics for the entities in your knowledge graph. Analytics always runs on a **serverless Databricks Lakeflow job** — there is no in-memory or SQL-pushdown fallback.

Because the job can take a while on large graphs, it runs **asynchronously** in the background. The **last** result is persisted in the registry (the `graph_analytics` table), so re-opening the Analytics page (or the Domain Validation cockpit) shows the previously computed result immediately without recomputing — a "Last computed …" line marks when it was produced.

> **Prerequisites.** Three conditions must all be met before a run can start; the Analytics panel tells you which one is missing if any of them fails:
>
> 1. **Admin toggle on** — an admin must enable *Compute large-graph metrics on Databricks* in **Settings → Global**. `ONTOBRICKS_ANALYTICS_JOB_ENABLED` sets the *initial* value for a new deployment; once an admin uses the checkbox their choice wins (including an explicit "off").
> 2. **Bundle deployed** — the Lakeflow job (`resources/graph_analytics.job.yml`) must be deployed via `make deploy`. OntoBricks resolves the job by name (suffix-matching so `[dev <user>]` prefixes work automatically).
> 3. **Domain built** — the domain must have been built at least once after this version of OntoBricks was deployed. Build always produces the R2RML-mapped triples as `catalog.schema.triplestore_<domain>_V<n>_data`. If that relation is absent or empty, the panel names this requirement and the remedy is a rebuild. Domains built before upgrading to this version need one rebuild.
>
> **What the job scores.** Analytics reads the mapped triples — the same relation regardless of whether your backend is Lakehouse, Lakebase or Neo4j. Inferred and cohort triples are out of scope; reasoning does not affect the KPIs.
>
> **View-only Lakehouse domains.** When `…_data` is a pass-through view rather than a table (see [Materialization modes](#materialization-modes-lakehouse)), each run first materializes a temporary `…_analytics` Delta snapshot and drops it when the run ends. The KPIs are identical; the run just carries the cost of one extra scan of your source tables up front, and needs a configured SQL warehouse to build the snapshot.
>
> **Betweenness and closeness are estimates.** The job samples `ONTOBRICKS_ANALYTICS_JOB_PIVOTS` source nodes (default **64**) and runs a breadth-first search from each (the Brandes–Pich approach). Both metrics carry an "Estimate" note on the ranking chart. Treat them as a ranking of the clear leaders, not as absolute values. If the BFS hits the depth cap (`ONTOBRICKS_ANALYTICS_JOB_MAX_DEPTH`, default **32**) before the graph is fully explored, betweenness and closeness are withheld entirely — reported as unavailable rather than as numbers — because truncated distance sums would be biased; their distribution tiles then read "Not computed for this run" and the ranking chart explains why. Raise `ONTOBRICKS_ANALYTICS_JOB_MAX_DEPTH` and re-run to resolve this. Set pivots to `0` to skip both metrics and make the job cheaper; setting pivots at or above the node count makes them exact.
>
> **Entity-type counts.** The *Instances* column in the entity-type profile table shows the full population of each class in the mapped graph, including isolated nodes (instances with no relationships). This is a more complete number than earlier releases, which showed only the connected instances on unfiltered runs — types that have isolated nodes will show higher counts.

#### Running an Analysis

1. Click **Run Analysis**. An **Analysis scope** dialog opens, because entity type only takes effect at launch — it is asked for here rather than left in the toolbar, where it could be changed after a run and no longer describe the result on screen.
2. (Optional) Pick an **entity type** to restrict the analysis to one class (e.g. "Customer"). The scope resets to **All types (full graph)** every time the dialog opens, so each run is a deliberate choice. Selecting a type shows only instances of that type in the charts while still computing metrics on the full connected subgraph for accuracy. The filter is applied in SQL inside the Lakeflow job, against the Delta snapshot — not by the graph store — so there is no in-memory limit to work around. **Cancel** closes the dialog without running.
3. Click **Run Analysis** in the dialog to launch. The analysis starts as a background task (tracked in the global task bell, top-right) and a spinner shows on the page behind while it runs — you can keep working elsewhere in the meantime. When it completes, the stored result loads automatically on the **Dashboard** tab: six KPI tiles appear (Nodes, Edges, Components, Avg Degree, Density, Elapsed), a distribution strip of five histogram tiles, and one full-width ranking chart for the selected metric. Each new run replaces the previous stored result for that domain version.

> **Looking for past runs?** The Analytics tab itself only ever shows the **last** result per domain version. The full run history — every analysis ever launched, across every version, including failed runs — lives on the **Runs** tab of the same page (see **Runs (Build / Analytics tabs)** above).

#### Reading the Dashboard

The **Dashboard** tab has three layers: KPI tiles, a **distribution strip**, and a **ranking chart**.

**Distribution strip.** Five small histogram tiles — PageRank, Betweenness, Degree, Closeness, Clustering — summarise the score distribution across **every scored node in the graph**. Each histogram uses 20 linear bins; the median and p90 shown in the tile caption are **interpolated approximations** from those bin counts (labelled ≈ in the UI). Click a tile to select that metric and redraw the ranking chart; a segmented control in the ranking section header mirrors the selection. The **Log scale** switch in the section header toolbar is selected by default and redraws all five tiles on a logarithmic count axis — useful for heavy-tailed metrics; turn it off to use raw linear counts. The caption notes when log scale is active because bar heights are no longer proportional to raw counts. If betweenness or closeness could not be computed for this run, that tile reads **Not computed for this run** instead of a histogram. Results computed before this redesign (legacy cached payloads) still show KPIs, the ranking chart and the detail table; distribution tiles prompt you to re-run the analysis.

| Metric | What it measures |
|--------|-----------------|
| **PageRank** | Global influence — nodes that are pointed to by other influential nodes rank highest |
| **Betweenness Centrality** | Bridging role — nodes that lie on many shortest paths between other nodes |
| **Degree Centrality** | Raw connectivity — fraction of other nodes this node is directly connected to |
| **Closeness Centrality** | Reachability — how quickly this node can reach every other node in the graph |
| **Clustering Coefficient** | Local density — fraction of a node's neighbors that are also connected to each other |

**Ranking chart.** One full-width ranked **point-and-line** chart shows **all scored nodes** for the selected metric (default PageRank), ordered by rank from left (highest score) to right (lowest score). The x-axis is rank position and the y-axis is the metric value. Metric switches reuse cached series when available and otherwise issue one request to `/dtwin/metrics/series`.

The SQL warehouse ranks every scored node, splits the ranks into **1,000 equal buckets**, and returns only the first and last node of each bucket with its original rank. The series is sorted, so those two points bound every value in between and the curve keeps its shape. The app therefore receives at most **2,000 points** whatever the graph size, and graphs with up to 1,000 nodes come back whole. The status line states both the exhaustive total and the rendered point count.

- **Click a point** to jump directly to that entity in the Graph Viewer (the filter is pre-populated).
- **Hover a point** to see rank, label, URI, and score in the tooltip.
- **Click the `?` button** on the ranking chart card header to open an explanation popup with the formula, a worked example, and guidance on why the metric matters.

Below the ranking chart, a **PageRank Detail Table** lists the top-N entities with all five metrics displayed as mini progress bars, providing full context for why a node ranks highly. Every row is clickable → Graph Viewer.

#### Data Model Health

After an analysis, a **Data Model Health** card shows entity types that may not benefit from graph storage:

| Column | Meaning |
|--------|---------|
| **Entity Type** | Class URI local name |
| **Instances** | Count of instances in the graph |
| **Rel. Predicates** | Distinct entity-to-entity relationship predicates (excludes `rdf:type`, `rdfs:label`, and literal attributes; counts both incoming and outgoing relationships) |
| **Temporal** | Whether any predicate name contains a temporal keyword (e.g. `date`, `timestamp`) |

An entity type is flagged as **flat / time-series** when:

- It has **0 relationship predicates** — all instances are fully isolated (no entity-entity relationships)
- It has **exactly 1 relationship predicate** across more than 20 instances — suggests a one-dimensional link

> Types flagged as flat may not rely on graph semantics. Consider **excluding** them from the sync or **replacing individual rows with aggregated facts** in the ontology.

The AI Interpretation agent also mentions flat types in its Key Findings and Recommendations sections.

#### Adjusting Table Top-N and Resetting

Use the **Top N** input at the top of the results section to control how many entities the **detail table** shows. The ranked chart remains exhaustive for the selected metric and is not truncated by this control. To analyse a different class, click **Run Analysis** again and pick the entity type in the **Analysis scope** dialog. The funnel line above the results names the scope the displayed result was computed with.

#### AI Interpretation

After an analysis completes, an **Interpret** button (✦ icon) appears in the toolbar.

1. Click **Interpret** — an AI agent (`agent_graph_interpreter`) calls the LLM saved in **Context → Configuration → AI**. The agent may call `get_entity_details` one or more times to look up specific top-ranked entities before writing its insights.
2. The **AI Insights** card renders three structured sections:
   - **Key Findings** — 2–4 sentences on the graph structure and standout patterns
   - **Notable Entities** — up to 5 entities with reasons they stand out; clicking an entity name navigates to the Graph Viewer
   - **Recommendations** — 2–4 actionable suggestions
3. Click **Add to audit trail** (journal icon in the card header) to save the AI insights as a comment on the current domain version. The discussion panel opens automatically so you can see the new entry.

> **Tip**: The LLM target used is the one saved in **Context → Configuration → AI**.
> With **No LLM** selected, Interpret remains visible but unavailable and
> provides guidance to configure a model.

#### Discussion Panel

Click the **Discussion** button (chat-bubble icon, top-right of the Analytics toolbar) to open the comments panel for the current domain version. All review decisions and saved AI insights appear here in chronological order with markdown rendering.

### Quality Checks (Sidebar)

Click **Data Quality** in the sidebar to run automated quality checks on your triple store data:

**Running Quality Checks:**
1. Ensure your triple store has been synchronized
2. Click **Run All Checks** button
3. Quality checks run **asynchronously** — a progress bar shows the current check being executed
4. You can navigate away and return; the task resumes from `sessionStorage`
5. Results are displayed with pass/fail status once all checks complete

**Summary Cards:**
- **Passed**: Number of checks that passed (green)
- **Warnings**: Number of checks that couldn't be validated (yellow)
- **Failed**: Number of checks with violations (red)

**Check Categories:**

1. **Cardinality Constraints**: Validates min/max/exact cardinality on relationships
   - Example: "Each Employee must have exactly 1 manager"
   
2. **Value Constraints**: Validates attribute values
   - **contains**: Value must contain a substring (e.g., email contains "@")
   - **startsWith**: Value must start with a prefix
   - **endsWith**: Value must end with a suffix
   - **equals**: Value must exactly match
   - **matches**: Value must match a regex pattern
   
3. **Relationship Properties**: Validates property characteristics
   - **Functional**: Each subject has at most one value
   - **Symmetric**: If A relates to B, then B relates to A
   - **Asymmetric**: If A relates to B, then B cannot relate to A
   - **Irreflexive**: No entity relates to itself
   
4. **Global Rules**: Validates global data integrity
   - **Require Labels**: All entities must have rdfs:label
   - **No Orphans**: No isolated entities (has relationships)

**Viewing Details:**
- Click the **code icon** to view the generated SQL used for the check
- Click the **violations count button** to see detailed violations in a modal
- The violations modal shows a grid with entity URIs and values that failed the check

### Data Quality — SHACL (Sidebar)

Click **Data Quality** in the Graph sidebar (**Compute** group) to run SHACL shape validations against the triple store:

1. Shapes defined in **Ontology → Data Quality** are listed with their category, target class, and severity
2. Click **Run Validation** to execute all enabled shapes
3. Each shape is compiled to SQL and executed against the triple store
4. Results show pass/fail status with violation counts and details
5. For small datasets, PySHACL can validate in-memory without SQL

### Business rules (Sidebar)

Click **Business rules** in the Graph sidebar (**Compute** group) to run the multi-phase reasoning pipeline:

1. **OWL 2 RL** — Forward-chaining deductive closure on the ontology (infers subclass hierarchies, domain/range typing, property entailments)
2. **IF-THEN Rules** — Evaluates user-defined rules (violation detection and optional materialization)
3. **Graph Reasoning** — Transitive closure, symmetric expansion and `owl:inverseOf` expansion, driven by the axioms declared in **Expr. & Axioms** (a self `propertyChain` `p ∘ p ⊑ p` makes `p` transitive; an `inverseOf` axiom adds the missing reverse triples, tagged `graph:inverse`). Neo4j does not support inverse expansion yet (logged no-op)
4. **Constraint Checking** — Validates cardinality, functional properties, value constraints, and global rules

Results are displayed as inferred triples and violations. Inferred triples can be **materialized** (written back) to the triple store.

Rule outputs are materialised in full: datatype results (literal objects such as `riskTier = "high"`) are persisted alongside entity links and class memberships.

On a Lakehouse backend, ticking both **Write to Delta table** and **Append to graph database** no longer writes every triple twice when the Delta target is the graph's own `…_inferred` table: OntoBricks runs a single replace-write instead (the table is emptied first, as the Delta write always did).

In the **Business rules** phase tree (Graph → Business rules), rule names are links: clicking one opens the rule editor in place (the IF-THEN graph editor for Simple rules, the SPARQL editor for Complex rules). Users without ontology edit rights see the rule read-only. After you save, the list refreshes and your ticked rules stay ticked.

Builders can use **Purge overrides** from the Build page ⋮ menu (Lakebase and
Lakehouse), **Purge** on **Business rules**, or **Intelligence → Configuration → Cohorts → Runs** to remove all materialized
reasoning and cohort triples from the
active graph. The confirmation dialog names the active graph and shows the
combined number of generated triples that will be deleted. The Cockpit
Knowledge Graph card exposes the same live **Materialized inferences** count;
it includes both reasoning and cohort output. Purging preserves mapped source
triples, saved rules, standalone Inference Delta targets, and cohort Unity
Catalog output tables. Neo4j reports the count as unavailable and does not
offer this operation because it cannot yet distinguish generated triples from
source triples safely.

---

## Step 4: Intelligence (Cohorts, Discovery & Simulation)

**Intelligence** is the workspace where you *learn from* and *experiment
with* a built knowledge graph. It never changes your source tables: Discovery
results are previews until you explicitly materialise them, and simulations
run on private copies.

This section describes every Intelligence page and its features. The full
operator guide — detailed how-tos, the energy walkthrough and troubleshooting —
is **[Intelligence](intelligence.md)**.

### Overview

The left sidebar has three groups. The app switcher always opens Intelligence
**Home** (tiles grouped like the sidebar).

| Group | Page | Business question it answers | Writes to the Original Graph? |
|-------|------|------------------------------|---------------------------|
| *(landing)* | **Home** | *Where do I start?* | Never |
| **Configuration** | **Cohorts** | *Which entities belong together according to rules I define?* | Only when you **Materialise** a cohort run |
| **Discovery** | **Analytics** | *Which entities matter most structurally (influence, bridges, density)?* | Never (reads the mapped graph; results cached in the registry) |
| **Discovery** | **Communities** | *Which entities are tightly connected to each other?* | Only when you **Materialize** the partition |
| **Discovery** | **Patterns** | *Which entities look alike (same kind of neighbourhood and profile)?* | Never (saved as a [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) snapshot) |
| **Simulation** | **Scenarios** | *What would change if these facts were true?* | Never (private sandbox per scenario) |
| **Simulation** | **Compare** | *How does a scenario differ from today's Original Graph, and what does it mean for the business?* | Never |

### Home

Opening **Intelligence** from the app switcher always lands on **Home**: a
directory of tiles grouped like the sidebar (Configuration, Discovery,
Simulation). Click a tile to open that page. The **?** on a tile and the
header **Help** button open the Intelligence guide in the Help Center; the
resources strip opens the Starter Guide, the Intelligence guide and the
Workflow.

### Cohorts (Configuration)

Cohorts group entities with explicit rules you can explain, for example
*customers who share the same substation and the same tariff family*. Unlike
Communities and Patterns, you decide the grouping logic.

- **Design** — pick the target class, the linking paths (which relationships
  connect members), the compatibility filters and the grouping type, then
  **Save**. You can also describe the rule in natural language and let the
  assistant draft it.
- **Runs** — pick a saved rule, **Preview** the groups it finds on the live
  graph, then **Materialise** them as `:inCohort` triples and/or a Unity
  Catalog table. **Outputs** configures those targets. **Purge**
  removes materialised cohort and reasoning triples.

Saved cohorts can be reused as the scope of a Scenario. Rule reference:
[Cohort discovery](advanced_features.md#cohort-discovery).

### Analytics (Discovery)

Analytics scores every entity of the mapped graph on five metrics: **PageRank**
(global influence), **Betweenness** (bridging role), **Degree** (raw
connectivity), **Closeness** (reachability) and **Clustering** (local density).
It never writes to the graph.

- **Run Analysis** — optionally restrict to one entity type, then run in the
  background on a serverless Databricks job.
- **Dashboard** — KPI tiles, one distribution histogram per metric, and a
  ranking chart. Click a point to open that entity in Explorer. **Top N**
  trims the detail table only.
- **Data Model Health** — flags entity types that look flat (no relationships,
  or one relationship across many instances): candidates to exclude from the
  sync.
- **AI Insights** — **Interpret** writes Key Findings, Notable Entities and
  Recommendations with the domain's LLM; **Add to audit trail** posts them on
  the domain version. Unavailable under **No LLM**.
- **Runs** — every analysis launched from this page, with scope, version,
  status, metrics, duration and details (failed runs included).

Chart internals and the job reference are in
[Analytics (Intelligence → Discovery)](#analytics-intelligence--discovery)
above and [Intelligence → Analytics](intelligence.md#discovery--analytics).

### Communities (Discovery)

Communities finds clusters of tightly connected entities, with no groups
defined in advance. It uses label propagation on a Databricks job and can be
limited to one entity type. Communities is an **experimental feature that is on
by default**: an admin can hide it (and refuse new Detect / Materialize runs)
with **Enable Intelligence → Discovery → Communities (experimental)** in
**Settings → Global → Experimental features**.

1. **Detect** — computes a bounded preview of the largest communities, with
   size statistics, modularity, rounds and whether the run converged.
2. **Materialize** — writes the partition into the graph as `Cluster` +
   `:inCluster` triples, so Explorer can colour and collapse it. It replaces
   the previous partition. The **Materialized (Explorer)** card shows what is
   currently in the graph.
3. **Purge** — removes the materialised partition. The last Detect preview is
   kept.

The **How it works** tab explains the algorithm in business terms.

### Patterns (Discovery)

Patterns finds entities that *look alike*: recurring neighbourhood profiles
for one entity type, even when the entities are not connected to each other.
The neighbourhood follows relationships in their own direction only (subject
to object), starting from each entity.

- **List** — saved runs. Every Detect run is saved automatically to Unity
  Catalog under the entity type and date/time; opening a card restores its
  catalog and diagrams.
- **New** (Detect) — choose the entity type, **Hops** (1–5), **Numeric bins**,
  **Min support** and **Refine top-N**. Each field has an (i) tooltip. The
  job runs on Databricks.
- **Run details** — KPIs: **Hops**, **Entities** (instances of the type in the
  run), **Patterns** (how many profiles were found) and **Coverage** (share of
  the type that follows at least one pattern). A collapsible bar chart ranks
  patterns by matching entities.
- **Pattern view** — the detail level (*Exact*, *Neighbours (1 hop)*, *Own
  attributes*, *Structure only*), a layered diagram (hover a box to highlight
  its path, hover an arrow for min / max / count), and **Matching entities**
  with links to Explorer.

The graph is never changed. The **How it works** tab explains the method.

### Scenarios (Simulation)

A scenario is a safe *what if*. It copies a slice of the graph (an entity
neighbourhood or a cohort) into a private sandbox, applies hypothetical facts,
re-runs the reasoning you ticked, and lists what would be added or removed.
The Original Graph is never modified.

- **List** — saved scenarios with scope, number of facts, status (*draft*,
  *running*, *ready*, *failed*) and the added / removed counts of the last run.
- **Workbench** — header buttons **Save**, **Run** and **Purge** (Purge drops
  the sandbox and keeps the scenario as a draft). Four tabs:
  - **General** — name, description, slice (*Entity neighbourhood* or *Cohort*),
    hops and entity cap.
  - **Hypothetical facts** — **Set** replaces a value, **Add** keeps existing
    values and adds one, **Remove** deletes one exact value or link. **Add
    fact** opens a three-step wizard (entity type → predicate → object).
    **Propose facts** lets an agent draft facts from a plain-language
    description; review them before you run.
  - **Reasoning** — T-Box (OWL 2 RL), Simple rules, Graph reasoning and Complex
    rules. Simple rules and graph reasoning are on by default; expand a group to
    tick individual rules.
  - **Results** — KPIs and two paged tables, **Added** (tagged *your fact* or
    *inferred*) and **Removed**. **Explorer** opens the sandbox.
- **From Explorer** — **Simulate from here** on any entity opens the workbench
  with that entity's neighbourhood already set as the scope.

Limits: a scope holds at most 5,000 entities and 250,000 copied triples. A
larger scope fails the run with a message instead of being cut silently.

### Compare (Simulation)

Compare answers *how would today's real graph differ if this scenario
happened, and what does it mean for the business?*

- **Graphs** — pick a **ready** scenario and the **Original Graph** (inferred or
  asserted only). The overlay loads automatically: grey unchanged, amber
  modified, green added, red removed. **Refresh** reloads it, **Metrics** shows
  exact counts, and **Selection & Guide** shows the details of a clicked node or
  link.
- **Evaluate** — type a business question in **Prompt** and press **Ask both**:
  the same question runs on the Original Graph and on the sandbox. **Business
  insights** comments on the difference, **Open report** builds a printable
  summary, and **Export PDF** uses the browser print dialog.

### Activity and run history

- Long operations (Detect, Materialize, Analytics, scenario Run) run in the
  background. Follow them in the navbar **Activity** panel and come back later.
- Each page keeps its last result. The full history is on **Analytics → Runs**
  and, for admins, in **Settings → Automation → Runs** (build, analytics,
  community, pattern and simulation runs for every domain).
- Every Intelligence page header has the **ontology discussion** button and the
  graph readiness badge. Section and item are part of the URL (for example
  `?section=patterns`), so a shared link reopens the same view.

### Before you start and typical flow

Before you start, save the domain and build the graph (**Graph → Management →
Build**). Analytics, Communities and Patterns also need *Compute large-graph
metrics on Databricks* in **Settings → Global** and the matching Databricks
jobs. Scenarios and Compare work on [Lakebase](https://docs.databricks.com/aws/en/oltp/), Lakehouse and Neo4j domains.

A typical first pass: **Analytics** (who is influential?) → **Communities**
(which groups are connected?) → **Patterns** (who looks alike?) → a **Cohort**
(turn an insight into a rule) → a **Scenario** from Explorer → **Compare** and
**Evaluate**. The end-to-end energy example is in the
[operator guide](intelligence.md#end-to-end-example-energy--utilities).

---

## Context Management & Version Control

OntoBricks stores contexts in the **[Lakebase](https://docs.databricks.com/aws/en/oltp/) registry** (Postgres) with built-in version control. Navigate to the **Context** page by clicking "Context" in the navigation bar.

### Context Structure

Each context is a named row family in the Lakebase registry (not a [Unity Catalog Volume](https://docs.databricks.com/aws/en/volumes/)):
- **Name**: CamelCase identifier (sanitized for catalog objects)
- **Versions**: Integer versions (`v1`, `v2`, …) with Draft / In Review / Published lifecycle
- **Contents**: Ontology, mappings, design layout, Knowledge Store parsed documents, and context metadata
- **Optional GitHub mirror**: reviewable commits of the same documents; Lakebase stays the source of truth

**What is Saved:**
- ✅ Ontology (classes, properties, constraints, rules, axioms)
- ✅ Mappings (entity and relationship mappings)
- ✅ Design layout (Studio positions and visual configuration)
- ✅ Context metadata (name, description, author)

**What is NOT Saved (Security):**
- ❌ Databricks credentials (host, token)
- ❌ Query results
- ❌ R2RML output (regenerated on load)
- ❌ Generated OWL (regenerated on load)

### Context → Configuration (Global Tab)

The **Global** tab in the Context → Configuration section contains the main context settings:

| Field | Description |
|-------|-------------|
| **Context Name** | CamelCase, alphanumeric only (e.g. `MyOntologyContext`). Defaults to `NewContext`. Non-alphanumeric characters are stripped automatically and words are capitalized as you type. |
| **Version** | Current version number with version selector. |
| **Base URI** | The base namespace for all ontology entities. By default, auto-generated from `Settings → Default Base URI Domain / ContextName#`. Toggle the **Custom** switch to enter a custom URI. Changing it does not rewrite existing IRIs: use **Ontology Studio → General → Align IRIs on Base URI** to move them. |
| **Description** | Free-text description of the context. |
| **Author** | Automatically pre-filled with the current Databricks user email. Editable. |
| **API / MCP** | Toggle **Expose via API & MCP** to make this context visible through the REST API (`/api/v1/domains`) and the MCP server. Disabled by default. Once exposed, the [MCP tab](#mcp-tab) narrows down which tools and ontology attachments the context actually publishes. |

#### AI Tab

Click **Browse** to search models available to the signed-in Databricks identity.
**New Context** uses the same picker. The list is grouped:

1. **[AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/)** first — [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) model services you can execute, including
   `system.ai.*` and custom three-part names such as
   `main.ai.monclaudesonnetamoi`. Refresh reloads the catalog. The identity needs
   Unity Catalog `EXECUTE`, or an effective `ALL_PRIVILEGES` grant inherited by
   the application [service principal](https://docs.databricks.com/aws/en/admin/users-groups/service-principals), on a Gateway service.
2. **[Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/) (Legacy)** — existing Serving endpoints.

Save the selection on the domain. Ontology generation, Assistant, Auto Icons,
Business Rules, Mapping Auto-Map and SQL generation, Graph Chat, and Analytics
Interpret all use that saved target; they do not pick a model independently.

#### Allowed LLMs (admin)

Admins can limit which LLMs are available under **Settings → Global →
Parameters → Allowed LLMs**: tick **Restrict available LLMs**, then move AI
Gateway services and Model Serving endpoints from **Available** (left, with a
filter) to **Allowed** (right) with **Select** and **Unselect**, and save.
Unticked (the default), every endpoint is available.

The list applies to everyone, admins included: **Browse** shows only allowed
models, saving a context with another model is rejected, and agents refuse to
run on it. A context that already uses a model you later remove still opens;
select an allowed model or **No LLM** before saving its configuration.

#### No LLM mode

Selecting **No LLM** and saving the domain is a strict domain-level opt-out.
All domain-scoped LLM actions remain visible but unavailable: Ontology
generation, Assistant and automatic icons, AI Business Rules, Mapping Auto-Map
and SQL generation, Graph Chat, and Analytics Interpret. Activating one points
you back to **Context → Configuration → AI** and does not start an LLM request.

The AI tab and **Browse** picker remain usable. Select and save an AI Gateway
model service or Model Serving endpoint to make the LLM actions available
again without reloading the page. Deterministic features remain available with
No LLM, including OWL/IF-THEN reasoning, SHACL validation, and cohort operations.

#### Backend Tab

| Field | Description |
|-------|-------------|
| **Backend** | Select the Graph DB engine for this domain (`lakebase`, `databricks` / Lakehouse, or `neo4j`). Build always also creates the Unity Catalog triple-store family below. |
| **Access type** | Lakehouse only. `Virtual Graph (no copy)` (default) makes `…_data` a pass-through view over the gateway — nothing is duplicated. `Materialized Graph` copies the mapped triples into `…_data` at build time. See [Materialization modes](#materialization-modes-lakehouse). |
| **Search cache** | Lakehouse and Lakebase. Off by default for new contexts (existing contexts keep their setting). Materializes adjacency, entity-search, and property indexes used by Explorer, GraphQL lists, and MCP `describe_entity`. Turn off to always read the live triple relation (Lakehouse Virtual Graph (no copy) then hits mapping SQL). Re-enabling does not reuse a stale snapshot — Build or **Refresh cache** is required first (`pending_refresh`). Request `cache=true`/`false` on find, filter, GraphQL, and MCP overrides the switch. |
| **Triple-Store** | Read-only. Base name in the domain's registry `catalog.schema`: `triplestore_<domain>_V<version>`. Build creates four related objects from that base (see below). |
| **Graph DB table** | Read-only. For Lakebase, the flat triple table name is derived as `g_<domain>_v<version>` in the configured Postgres schema (default `ontobricks_graph`). |

When you **commit** the domain name (blur the field or trigger `change`) or change the **Version**, the Triple Store FQN and Graph DB table name are **recomputed** so they match the naming rules the server will use on save — without waiting for a round-trip.

**Lakehouse objects created by Build** (always, in the registry `catalog.schema`):

| Object | Kind | What it is for |
|--------|------|----------------|
| `triplestore_<domain>_V<n>` | VIEW | Live R2RML mapping over your source tables |
| `…_data` | Delta TABLE *or* VIEW | Mapped triples — what **Analytics** reads; also the bulk half of the graph. A pass-through view by default (`Virtual Graph (no copy)`); a Delta table under `Materialized Graph` access type |
| `…_overrides` | Delta TABLE | Your edits (added, modified or deleted triples) plus reasoning / cohort triples. A Build keeps your edits |
| `…_graph` | VIEW | `_data` with your overrides applied — what Explorer and most graph reads use |
| `…_asserted` | VIEW | `_data` with only your edits applied (no derived triples) |

Full detail: [Architecture → Lakehouse Unity Catalog objects](architecture.md#lakehouse-unity-catalog-objects).

**Backend details:**

| Backend | Storage | Sync | Best for |
|---------|---------|------|----------|
| **Lakehouse (Delta)** | The UC objects above ([SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/)) | Build CTAS + companion tables, or Virtual Graph (no copy) | Unity Catalog governance, analytics on the mapped snapshot, no separate graph DB |
| **Lakebase Postgres** | Flat `(subject, predicate, object)` table on the App-bound Lakebase instance | App-managed (`COPY FROM STDIN`) or managed-synced (Lakeflow) | Low-latency reads from the FastAPI process, reasoning, BFS / cohort builds |
| **Neo4j** | Bolt-connected property graph | Build `MERGE` of mapped triples | Cypher traversal workloads |

The full copy / no-copy matrix (who creates each object, Build vs Refresh
adjacency, warehouses) is in
[Architecture → Backend capability and object lifecycle](architecture.md#backend-capability-and-object-lifecycle).
Short version:

| Backend / mode | Copy of mapped triples? | How they are created | Indexes (`_adj_*`, `_entity_search`, `_props`) |
|----------------|-------------------------|----------------------|--------------------------------------|
| Lakehouse · **Materialized** | Yes — `_data` TABLE | Build CTAS + `OPTIMIZE` on the Build SQL Warehouse | Physical Delta tables rebuilt at end of Build and by **Refresh cache** |
| Lakehouse · **Virtual Graph (no copy)** | No — `_data` is a pass-through VIEW | Build only refreshes VIEW DDL | Still physical Delta tables (a snapshot of hops/search). Refresh cache recaptures live sources |
| Lakebase · **app_managed** | Yes, twice: UC `_data` TABLE + Postgres `_sync` | App streams warehouse rows into `_sync`; `__overrides` holds edits and derived rows; readers use the union view | Postgres tables rebuilt from that union view |
| Lakebase · **managed_synced** | Yes, twice: UC `_data` TABLE + Lakeflow `_sync` | Lakeflow owns `_sync`; the app owns `__overrides` and the union view | Same Postgres index rebuild |
| Neo4j | Yes, twice: UC `_data` TABLE + Neo4j nodes | Build `MERGE` | None — native Bolt traversal |

**Performance:**
- **Delta** materialises the R2RML VIEW into `_data` with **[Liquid Clustering](https://docs.databricks.com/aws/en/delta/clustering)** (`CLUSTER BY (predicate, subject)`), co-locating rows by predicate and subject for faster filtering. After each build, an `OPTIMIZE` runs on `_data` to compact files and apply the clustering layout. Interactive reads typically hit the `_graph` union VIEW. **Overview** and the KG status badge read the graph-index companions (`_entity_search`, `_adj_*`, `_props`) instead of `COUNT(*)` on that VIEW — a pass-through `_graph` on a large mapping would otherwise time out. Under `Virtual Graph (no copy)` there is nothing to cluster or optimise on `_data`, and SPARQL / uncached traversals still re-execute the mapping SQL.
- **Lakebase** stores triples in Postgres flat tables. Two modes are available: `managed_synced` (what Settings → Lakebase proposes: Databricks Lakeflow Snapshot-syncs a table from the mapped view; Triggered/Continuous need CDF and cannot run on a view) and `app_managed` (the app streams batches via `COPY FROM STDIN`, used at runtime when `sync_mode` was never saved).

#### Materialization modes (Lakehouse)

A Lakehouse domain chooses how `…_data` is built, in **Context → Configuration →
Backend → Access type**. The rest of the object family is identical
either way, and a change takes effect on the next Build.

| | Virtual Graph (no copy) (default) | Materialized Graph |
|---|---|---|
| `…_data` | View: `SELECT subject, predicate, object FROM <gateway view>` | Delta table, `CLUSTER BY (predicate, subject)` |
| Storage used | None | One copy of every mapped triple |
| Build time | Near-instant — only DDL runs | Proportional to graph size (CTAS + `OPTIMIZE`) |
| Freshness | Always live: every read re-runs the mapping SQL | As of the last Build |
| Query cost | Re-executes the R2RML SQL against your source tables | One scan of a clustered Delta table |

Two things are unaffected by the choice:

- **Edits and inferred triples** keep their own `…_overrides` Delta table.
  They have no source table to be derived from, so they always land in real
  storage. Deleting or modifying a mapped value adds an override row; the
  mapped value is hidden, not erased, so it is stable across Builds.
- **Graph Analytics** always scans a Delta table. For a view-only domain the
  job materializes a temporary `…_analytics` snapshot for the duration of one
  run and drops it at the end — its iterative BFS would otherwise re-run the
  whole mapping query on every pass. A leftover snapshot (from a run that died)
  is listed under **Settings → Lakehouse** and can be purged there.

Pick `Virtual Graph (no copy)` when source data changes constantly and you would rather pay
per query than rebuild, or when duplicating the triples is not acceptable for
governance or cost reasons. Keep the default when the graph is queried
interactively — Explorer, GraphQL and reasoning all read through `…_graph`, and
each of those reads inherits the mapping query's cost in view-only mode.

#### MCP Tab

Controls what an MCP client sees **after it selects this domain**. The **API /
MCP** toggle on the Global tab decides *whether* the domain is reachable at
all; this tab decides *how much of it* is published once it is. Nothing here
affects the authoring UI, which always shows the full ontology.

A domain that has never been configured keeps the pre-0.8 behaviour: every
tool exposed, every attachment surfaced normally.

**Exposed Tools** — one checkbox per domain-scoped tool (`list_entity_types`,
`describe_entity`, `get_status`, `get_graphql_schema`, `query_graphql`,
`get_entity_context`, `invoke_entity_action`), with a **Select all** master
checkbox. Unchecking a tool removes it from the client's tool list for any
session on this domain, and refuses the call if a client tries it from a
stale, cached list.

The four registry-level tools (`list_domains`, `select_domain`,
`list_domain_versions`, `get_design_status`) are listed read-only underneath.
They run *before* a domain is resolved, so no per-domain policy can govern
them — hiding `select_domain` would make the domain both unusable and
unrecoverable.

**Ontology Context** — the three attachments each take one of three states:

| State | Effect |
|-------|--------|
| **Preferred** | The follow-up hint the model reads becomes a directive instruction (*"ALWAYS follow these bridges…"*) instead of a neutral mention. Nothing is reordered and no payload changes. |
| **Normal** | Default behaviour. |
| **Disabled** | The element is withheld from every MCP and external REST response. |

| Attachment | What it covers |
|------------|----------------|
| **Datasets** | The Unity Catalog tables, views, or metric views linked to a class (one or more). |
| **Bridges** | Cross-domain links declared between ontology classes. |
| **Actions** | Unity Catalog functions declared on a class. |
| **Virtual attributes** | Class attributes computed on demand by a Unity Catalog function instead of being mapped. |
| **Business rules** | IF-THEN rules attached to a class that can be run on an entity (`run_entity_business_rule`). |

> **The Actions overlap.** The `invoke_entity_action` *tool* and the
> **Actions** *context element* are two switches over the same feature.
> Setting the element to **Disabled** also refuses invocation, even when the
> tool stays checked — otherwise a client that already learned a function name
> could keep running it after the names stopped being advertised. **Virtual
> attributes** behaves the same way: disabled, it refuses
> `compute_virtual_attributes(entity_uri)` (and the inline
> `compute_virtual_attributes=True` flag on `get_entity_context`) rather than
> answering with nothing.

Use **Preferred** to steer an agent that under-uses a genuinely useful
attachment, and **Disabled** to keep a sensitive dataset, a private bridge
target, or a side-effecting function out of the model's reach entirely.
Disabling is enforced server-side, so it holds for direct REST callers too,
not only for the MCP process.

The policy is a **domain-level** setting, not a per-version one: like the
review quorum, it lives on the domain itself and applies to every one of its
versions. Editing it while V2 is loaded also changes what V1 publishes, and
saving any version persists it. It travels with the domain through exports and
imports. See [Per-domain MCP policy](mcp.md#per-domain-mcp-policy) for the
wire format.

### Saving Contexts

#### First Save

1. Open **Context → Configuration** (Global tab)
2. Fill in the context details:
   - **Context Name**: CamelCase name (also used for the registry folder and catalog object names)
   - **Description**: Optional description
   - **Author**: Your name (auto-filled from Databricks)
3. Click **Save** in the top bar

If a context with the **same sanitized name** already exists in the registry, the save is **blocked** (inline validation on the context name and a final check when you confirm save) — pick a different CamelCase name.

OntoBricks writes the context version to the Lakebase registry.

#### Subsequent Saves

When you save an existing context:
- The current version is **overwritten**
- Use **New Version** (Versions popup or Context → Versions) to preserve history

### General page (Cockpit)

Under **Context → General** (the first item of the Context menu, before **Configuration**), tiles summarise registry and build readiness. The page paints **per section** with its own spinner: ontology / mapping / asset tiles arrive first (in-session), then the documents count and Knowledge Graph status (live UC / Lakebase checks) fill in as they complete — there is no full-page wait. The **Published Version** tile shows the numeric-latest **PUBLISHED** registry version. The external API and MCP can target **any** version (`domain_version`); when omitted they use the numeric-latest version regardless of status. That can differ from the version you have **loaded** in the editor; when it does, the tile adds a *(not loaded)* hint.

#### Version lifecycle (DRAFT / IN-REVIEW / PUBLISHED)

Every domain version carries a **lifecycle status**, shown as a colour-coded badge wherever the domain + version appears (navbar, Context → Configuration, Registry → Browse, Context → Versions, and the query headers):

- **DRAFT** (amber) — editable. New versions always start here.
- **IN-REVIEW** (blue) — locked for editing, pending review. Requires a successful build first.
- **PUBLISHED** (green) — locked for editing. The API/MCP also serve DRAFT and IN-REVIEW versions.

Transitions are made from **Registry → Browse** (or Context → Configuration):
DRAFT → IN-REVIEW → PUBLISHED (admin or builder), IN-REVIEW → DRAFT (admin or builder), and PUBLISHED → DRAFT (admin only). While a version is **not DRAFT**, its ontology/mapping editors and metadata/document writes stay locked. Builders and admins can still use **Build** (`/dtwin/sync/start`), **Load** (`/dtwin/sync/load`), and reasoning materialisation to refresh graph data from the frozen design without reverting the version to DRAFT. Read-only Knowledge Graph operations (Explorer filter/expand, stats, status, etc.) also remain fully accessible regardless of lifecycle status.

#### Single-editor concurrency (open in edit vs. view) & the Close button

To keep two people from silently overwriting each other, a **DRAFT** version can only be
**edited by one user at a time**:

- The **first** person to open a DRAFT domain gets it in **edit mode**.
- Anyone who opens the **same** domain/version afterwards gets it **read-only (view mode)**,
  with a banner naming the current editor. All write surfaces are disabled — they can still
  browse, query and inspect everything.
- The lock is **held until the editor explicitly closes the domain**, or until their
  editing session goes idle for the lease period (10 minutes by default). Simply navigating
  around the app keeps the lease alive automatically, and closing a tab does **not** hand the
  domain to someone else straight away — the editor keeps it until they click **Close** (top bar
  or workspace map header) or the lease lapses. The top-bar **Open** button does not release the
  lock; it only opens the Contexts popup. The editor's browser quietly renews the lease in the background while the
  domain is open, so an actively-used session never expires. **Hover the domain name in the
  top navbar** while you are editing to see a live countdown of the remaining lease (the time
  before it would expire if the tab went idle).
- **Opening a different context closes the current one for you.** Loading another context
  (navbar **Load Context**, or **Registry → Browse → Load**) releases your lock on the
  previously-open context **before** the new one opens, so you never hold two locks at once.
  Switching to another **version of the same context** releases the old version's lock
  **after** the new version loads.

**Closing a context** — the top sub-navigation shows the context name and its version (`vN ▾`), then
**Close** and **Save** (persist the context to the registry). The version crumb opens the version
switcher (see below). Clicking **Close** asks whether to *save
before closing* (**Save & Close** / **Close without saving** / **Cancel**), then releases the
edit lock and returns you to the Home page. Once you close, the next person can open the
context in edit mode.

**Switching version** — click the version crumb (`vN ▾`, right after the domain name) to open a popup
listing every version of the currently open domain, with the current one flagged. The popup also has
**New Version** to create the next draft. Pick the
current version to **reload** it from the Registry (discarding in-session edits) or another
version to **switch** to it. On a **DRAFT** version, a *"Save my changes before switching"*
box is ticked by default — leave it on to persist your work first, or untick it to discard
unsaved changes. On an **IN-REVIEW** or **PUBLISHED** version the version picker stays
available but the save option is disabled (those versions are read-only).

**Stuck lock?** A lock left behind (e.g. a browser that crashed without closing) clears
itself: once its lease lapses (no renew for the TTL, 10 minutes by default) the next person
to open the version silently reclaims it — no admin action needed. If the original editor
comes back after that, they see a *"your editing session expired"* banner and can **Reload**
to reconnect (regaining edit if no one else has taken over). For an immediate hand-off there
are also two manual paths:

- An **app-admin** viewing the locked version gets a **Take over editing** button that
  reclaims the lock; the previous editor becomes read-only on their next page load.
- From **Settings → Admin → Locks** (admin only), an admin sees *every* active edit-lock
  across the registry — domain, version, lifecycle status, who holds it, when it was
  acquired, and whether its lease has gone stale — and can **force-unlock** any of them
  without opening that domain first (a confirmation dialog names the domain, version, and
  holder).

> The lease TTL is configurable from **Settings → Global → Edit Lock Lease (minutes)**
> (admin-only; default 10 min). It can also be set via the `ONTOBRICKS_EDIT_LOCK_TTL_S`
> environment variable (seconds; default `600`) — the Settings value takes precedence over
> the env var when set. Set either to `0` to disable auto-expiry entirely and require an
> explicit Close / admin take-over, as in earlier releases.

A version also releases its lock automatically when it leaves DRAFT (submitted for review /
published). The read-only banner and the sidebar role badge both name the current holder,
so viewers know exactly who to ask to close the domain.

> The same user opening the domain in two tabs shares one lock (it is keyed by e-mail), so
> a reload or a second tab never locks you out of your own domain.

#### Validation & Review workflow (My Tasks + Context → Governance → Publication)

For a guided, business-user-oriented review on top of the raw lifecycle, OntoBricks adds a
review workflow that collects reviewer sign-offs and keeps a durable audit trail.

The **Context → Publication Workflow** page has three tabs: **Workflow** (lifecycle, then the
Serve card on the left two thirds and the consistency checks and context access on the right
third), **Objects** (the physical objects the version built in its graph backend, moved here
from the Initialize page) and **Audit** (the audit trail of every decision). The tab is kept in
the URL (`?section=review&tab=objects`, `tab=audit`).

- **Home → My Tasks** — a cross-domain worklist of the versions that need *you* (shown on
  the home page when you have pending items). Each row shows the domain, version, status,
  sign-off progress, and the action available to you: **Submit for review** (builders/admins,
  on a built DRAFT), **Review & sign off** (any domain member, on an IN-REVIEW version), or
  **Publish** (builders/admins, once the quorum is met). "Review & sign off" loads the domain
  and opens its Validation workspace.
- **Context → Governance → Publication** — the per-version review workspace:
  - **Lifecycle & Draft readiness checklist** — the three-stage diagram (**Draft → In Review → Published**) shows a live readiness checklist inside the **Draft** stage (`<progress>` counter + per-item status and direct links to Ontology Studio, Initialize / Mapping, Rules, and Context Backend). Graphless contexts (*No Backend*) skip mapping and graph-build prerequisites. Outside Draft, the checklist collapses into a compact summary while the **In Review** and **Published** stages show sign-off progress, published date, and active Serve target.
  - **Consistency checks** — a soft readiness summary (ontology valid, mapping complete, warehouse configured, Knowledge Graph initialized) with live counts and direct **Edit / Fix** shortcuts to each configuration screen. These checks are advisory and never block publishing.
  - **Context access & External Contexts** — show the current context's team/role assignments and linked external contexts (virtual entity sources) with direct **Manage** / **Edit** shortcuts.
  - **Your actions** — context-aware buttons in the page header, above the tabs: Submit for
    review, **Approve** / **Request changes** (with an optional comment for the audit trail),
    Publish, or Back to Draft. **Submit for review** and **Publish** are the filled primary
    button, always right-most; the chat-bubble icon next to them opens the context
    discussion. Notes that explain a missing action (for example why Submit is blocked, or
    the admin quorum override) appear under the Lifecycle diagram.
  - **Audit trail** — Context → Governance → Audit trail **Status** tab lists every decision (submitted, approved, changes requested,
    published, reopened) with the actor, timestamp, comment, and the `from → to` status
    snapshot for lifecycle transitions. Ontology and mapping edits live on their own tabs
    as compact `entity | field | old → new` rows (relationships are object properties;
    IF-THEN, SHACL, groups, axioms, expressions, and business-rule CRUD are included). The
    **GitHub** tab lists mirror commits, tags, and generation warnings for that version
    (see [Configuration → GitHub](#configuration--github-repository-mirror)). Entries
    appear after the domain is saved to the registry. The Generate wizard still records one
    summary line rather than a per-element diff.
- **Serve (Publish & Serve)** — the graph is always *built* in the Lakehouse. The target
  that receives the graph is chosen on **Context Backend** (backend, non-secret overrides,
  search cache). The **Serve** card of the Publication page shows that target (read-only,
  with its brand icon), the state of the served graph, a progress bar while the Serve runs,
  and the list of the **objects the Serve creates** (collapsed by default; before the first Serve:
  *Objects to be created*; afterwards: *Objects created by this Serve*), grouped by source with their
  kind (table, view, synced table, graph). The list is a preview derived from the Serve
  target and the search-cache switch; it never connects to the backend:
  - **Backend** — *Lakehouse (in place)* (default; nothing is copied), *Lakebase* or
    *Neo4j*. Each backend exposes a few **non-secret overrides** (for example the Lakebase
    schema or the Neo4j database name). Credentials are never entered here: they stay in
    **Settings** / Databricks secrets, and a secret-bearing override is rejected.
  - **Publish & Serve** — Lakehouse and *No Backend* publish immediately. Lakebase and
    Neo4j start a background Serve (the Serve card shows its progress bar with the Serve
    steps beneath it — same per-step log as the former Build page: status icon, duration and
    the live detail of the running step — and the Activity Center lists the task). The version only
    becomes **PUBLISHED** after the Serve succeeds; on failure it stays **IN-REVIEW** with
    its sign-offs, the error is shown, and you can retry.
  - **Refresh** — once a version is *online*, **Refresh** re-projects the Lakehouse graph
    to the backend. A failed refresh keeps the version online and records the error.
    **Settings → Automation → Scheduler** can run a *Serve refresh* on a schedule. Scheduled
    tasks only apply to published contexts: Build and Publish are never scheduled.
  - **Published versions read from the backend** — while a version is **PUBLISHED**,
    Graph → **Overview**, **Explorer**, **Query** and **Chat** read the serve backend only;
    the initialized graph is no longer reachable from the UI, and a backend that cannot be
    reached is reported as an error rather than silently replaced by the initialized graph. On
    Lakebase and Neo4j, SPARQL runs in memory over the served graph (large graphs are refused
    — use GraphQL) and simulation sandboxes are not offered in the Explorer. **Data Quality**
    and **Business rules** are disabled (menu entries, Home tiles, and the data-quality and
    business-rule actions of Explorer entities); reopen the version as a draft to use them.
  - **Reopen** — PUBLISHED → DRAFT resets the serve state and can optionally drop the
    served graph. A running Serve blocks reopen. Simulations always run on the Lakehouse
    build, never on the served backend.
  - **One published version per context** — publishing a version automatically sends the
    previously **PUBLISHED** version of the same context back to **DRAFT** (its serve state
    is reset to *not served*, and the audit trail records "Superseded by version N"). The
    switch is atomic, so a context never shows zero or two published versions. A Serve
    running on the currently published version blocks the new publish until it finishes. The
    superseded version's graph stays in the Lakebase / Neo4j store until the version is
    served again.
- **Roles & quorum** — Submit and Publish stay builder/admin. **Publish** unlocks for a
  builder only once the **sign-off quorum** is reached; an **admin** (app-level or domain-level)
  may **publish at any time, overriding the quorum** (the override is flagged in the audit
  trail). The quorum is a **per-domain** setting (default `1`), configured on
  **Context → Configuration → Global** ("Sign-off quorum") and applied to every version of that
  domain. **Sign-off** (approve / request changes) is open to any principal with a role on the
  domain; **request changes** sends the version back to DRAFT for editing. **Reopen**
  (PUBLISHED → DRAFT) is admin-only.
- **Persistence** — every decision is stored append-only in the `domain_review_events`
  registry table, so the full "who validated what, when" history survives restarts and is
  queryable.

### Version Management (Context → Versions)

Context → Versions presents saved versions as newest-first cards. Each card
shows lifecycle status, description, author, last update, last build, and
whether the version is Loaded or Latest. Lifecycle status is independent from
the API/MCP **Active** selection managed in **Registry → Browse**.

- **Lifecycle:** permitted Submit for Review, Return to Draft, Publish, and
  Reopen actions appear directly on the card. Disabled actions explain their
  unmet precondition. A successful transition immediately refreshes the
  cards, navbar status, lifecycle badges, and read-only page state.
- **Load:** loads another version after confirming that unsaved changes will
  be discarded.
- **Delete:** app administrators may permanently delete only an older,
  unloaded Draft version. Loaded, latest, In Review, and Published versions
  are protected. The confirmation names the domain and version and warns that
  Knowledge Store content is permanently removed. The registry row deletion
  atomically checks that the version is still Draft before Knowledge Store
  cleanup begins. These operations use separate storage APIs and cannot share
  one transaction: if cleanup fails after metadata deletion, OntoBricks
  reports a 5xx partial-deletion error instead of claiming success.
- **New Version:** branches the current state into the next Draft version.
- **Reload Saved:** discards local edits and reloads the loaded version.

#### Creating a New Version

1. Open **Context** → **Versions** → **New Version**, or click **New Version** in the navbar **Versions** popup. Both entry points share the same ungated create-version workflow.
2. OntoBricks increments the version number, saves under `/domains/<folder>/V<n>/`, and keeps prior versions. After you confirm from the popup, the popup closes and the branded loading overlay stays until the new version is loaded; a failure restores the popup.

#### Loading a Context from Registry

1. Use **Load Context** in the top navbar (or **Registry → Browse** → **Load** on a version row, **Home → Open**, or Context → Versions load/reload).
2. Pick a domain and version in the dialog. Editability follows lifecycle
   status: Draft versions are editable, while In Review and Published versions
   are read-only, whether or not they are the latest.
3. OntoBricks always opens **Context → Home** (`/domain/?section=home`).
   It does not stay on Home or reload Registry Browse. Publication and
   Validation entry points that already jump to `?section=review` are unchanged.

#### Cloning a Context

Administrators can clone a context from **Registry → Browse**: hover a context row and click the
**Clone** button (next to Delete).

1. Enter the **new context name** (CamelCase alphanumeric, same rules as *New Context*).
2. Pick the **source version** (the latest is preselected). It becomes **v1** of the new context.
3. Check the **Base URI**. It is prefilled as `<default Base URI>/<Name>#` and follows the name until you
   edit it (then it is stored as a custom URI). It must differ from the source's Base URI, because
   every URI of the source (classes, properties, mapping) is rewritten under the new prefix.
4. Click **Clone Context**. The new context appears in the list with a single **DRAFT** version.

Copied: ontology, mapping, settings and the parsed Knowledge Store documents. Not copied: the built
graph and its caches (build the clone to create them), build and analytics history, comments, tasks,
schedules, role assignments, and what-if scenarios. A name that already exists is refused. If the
documents cannot be copied the clone is still created and a warning is shown.

Entity and relationship IRIs are re-homed under the clone's Base URI (`<Base URI><LocalName>`), including
those the source had minted in an older namespace such as `https://ontobricks.com/ontology#`. External
vocabularies and entities linked to or copied from another context keep their IRI. The response reports
the count as `iris_aligned`.

API: `POST /settings/registry/domains/{name}/clone` (admin) with
`{"new_name", "version", "base_uri", "base_uri_auto"}`.

The Home page shows two launch tiles (**Contexts** and **My tasks**) that open the
Registry popup, and the **Context ecosystem** canvas directly under them (it is no
longer part of the popup). The canvas always draws **every** context of the registry,
linked or not (isolated ones carry a *no links* badge), and the links between them with
two kinds of arrows: a solid blue arrow for a **bridge** (a class declares a counterpart
entity in another context) and a dashed green open arrow for a **virtual link** (a
virtual/reference entity mapped in another context points at its source entity). A
legend above the canvas names both. Each context bubble carries a small badge on its
top-left edge with its graph backend (the Lakebase, Lakehouse or Neo4j logo, or a slash for
*No backend*), the same as the Backend column of the Contexts table. A link whose other end is not in the registry (for
example a bridge to a deleted or renamed context) is still drawn: the missing context shows as
a red dotted *not in registry* bubble. The canvas sits directly on the page background
(no white card). Click a **context name** to open it: a small popup lists the available
versions (with their status; the loaded one is flagged) and clicking one loads it after
the usual confirmation; a context with a single version skips the popup and loads
directly (if that version is already loaded you are simply taken to it). Drag the handle under the canvas to resize its
height (Up/Down arrow keys when focused, double-click to reset; the height is kept for
the browser session). OntoBricks briefly reuses a recently loaded Browse list and loads
the canvas after the Contexts list; a spinner shows until the graph is ready. Deleting a
version or importing an `.obx` file refreshes the canvas automatically; use its
**Refresh** button for an immediate server refresh.

### Version status (loaded vs latest vs MCP-active)

Four related ideas:

| Concept | Meaning |
|---------|---------|
| **Loaded version** | The `v{n}` document currently in your browser session. |
| **Latest on disk** | Highest version number in the registry folder. When your loaded version is **not** the latest, the UI treats many writes as read-only. |
| **Lifecycle status** | The version's Draft, In Review, or Published review state. Card actions change this state; it does not select the API/MCP version. |
| **Active (API/MCP)** | The one version flagged for external tools and MCP — shown on the Cockpit **Active Version** tile and changed only from **Registry → Browse**. |

### Context Save/Load

Contexts are saved as versioned documents in the Lakebase registry. Use the **Save** button (in the context sub-navigation; a yellow dot means there are registry changes not yet saved, and **Ctrl+S** / **⌘S** saves) and the **Load Context** option in the top menu to persist and restore your work; after a generic load the app opens **Context → Home**. The version crumb (`vN ▾`) reloads the current context or loads another of its versions from the Registry (that also lands on Home), and the **Close** button releases the edit lock and returns you to the Registry Home page.

### Best Practices for Version Control

1. **Version Before Major Changes**: Create a new version before significant ontology modifications
2. **Use Descriptive Names**: Choose domain names that clearly identify the subject area
3. **Document Versions**: Use the description field to note changes between versions
4. **Regular Saves**: Save frequently to avoid losing work
5. **Test After Loading**: Verify R2RML regeneration after loading older versions

---

## Best Practices

### Ontology Design

1. **Use Meaningful Names**: Choose clear, descriptive names
2. **Consistent Naming**: Use CamelCase for classes, camelCase for properties
3. **Start Simple**: Begin with core entities, add complexity later
4. **Use Studio**: The Studio view makes it easy to see relationships
5. **Choose Good Icons**: Visual icons help identify entities in graphs
6. **Set Relationship Directions**: Be explicit about data flow direction
7. **Use Inheritance Wisely**: Create class hierarchies for shared attributes
8. **Avoid Deep Hierarchies**: Keep inheritance chains shallow (2-3 levels max)

### Mapping Strategy

1. **Map Core Entities First**: Start with main entity types
2. **Verify ID Columns**: Ensure IDs are unique and stable
3. **Test SQL Queries**: Always test relationship queries before saving
4. **Use Consistent Column Types**: Source/target columns should match entity IDs
5. **Exclude Irrelevant Attributes Early**: Before running Auto-Map, open each entity's Status tab and uncheck attributes you don't need. Auto-Map will skip excluded attributes, producing leaner SQL with no extra columns.
6. **Quote Special Column Names**: If a source column contains spaces, hyphens, or dots, use backtick quoting in your SQL (`` `column name` AS column_name ``) so the mapping and R2RML export work correctly.
7. **Quote [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) tables per segment**: Write `catalog.schema.table` or `` `catalog`.`schema`.`table` ``. A single pair of backticks around the whole three-level name is illegal Spark SQL; Mapping save, Auto-Map, and Diagnostics rewrite or flag it.
8. **Use Metadata Quality Warning**: Check the Auto-Map page for the metadata quality warning before running Auto-Map — adding table and column descriptions in Context → Metadata → Unity Catalog significantly improves mapping accuracy.

### Knowledge Graph Tips

1. **Sync After Changes**: Re-synchronize after modifying ontology or mappings
2. **Check Quality**: Run quality checks after syncing to catch constraint violations early
3. **Use Graph Viewer**: The interactive graph is the best way to explore entity relationships
4. **Review Triples**: Browse the triples grid to verify the generated data looks correct
5. **Performance**: The `/stats` API aggregates all scalar metrics in a single SQL query and the `/triples/find` BFS traversal uses a recursive CTE, minimizing [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) round trips
6. **Programmatic Access**: Use the Knowledge Graph API (`/api/v1/digitaltwin/`) or the MCP server for programmatic and conversational access to your graph viewer
7. **Use Analytics for Governance**: Run the Analytics section after each sync to spot high-influence entities (PageRank), bottlenecks (Betweenness), and isolated sub-graphs (connected components count > 1). Use the AI Interpretation feature to get an instant narrative summary of the graph structure.
8. **Save Insights to Audit Trail**: After interpreting analytics results, click **Add to audit trail** to keep a record of the AI-generated observations in the domain's review history.

---

## GraphQL API

Once your triple store is materialized (synced via Knowledge Graph), OntoBricks automatically provides a **typed GraphQL API** for each domain. The schema is auto-generated from the ontology — no manual configuration required.

### Accessing GraphQL

1. Navigate to **Settings** → **Developer** → **API** and scroll to the
   **GraphQL API** section. The domain selector lists registry domains and
   every version; graph Try-it actions remain disabled for ontology-only or
   not-yet-built domains while ontology actions stay available.
2. Alternatively, visit `/graphql/{domain_name}` to open the **GraphiQL Playground** directly

### Available Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/graphql` | GET | List API-enabled domains with a materialized graph |
| `/graphql/{domain_name}` | GET | Open GraphiQL playground for a domain |
| `/graphql/{domain_name}` | POST | Execute a GraphQL query |
| `/graphql/{domain_name}/schema` | GET | Get the SDL (Schema Definition Language) |

### Querying with GraphQL

The auto-generated schema provides two resolvers per ontology class:
- **`all<ClassName>`**: List entities with optional `limit`, `offset`, and `search` parameters
- **`<className>`**: Fetch a single entity by `id`

**Example query** (for an ontology with `Customer` and `Interaction` classes):

```graphql
{
  allCustomer(limit: 10, search: "Smith") {
    id
    label
    email
    hasInteraction {
      label
      date
    }
  }
}
```

### Schema Introspection

Use the SDL endpoint to inspect the full schema:

```bash
curl http://localhost:8000/graphql/my_domain/schema
```

This returns the complete type definitions, which is useful for integrating with external tools or for LLM agents to discover the data model programmatically.

### Tips

1. **Nested Traversal**: Unlike flat triple queries, GraphQL lets you traverse relationships (e.g., `customer → interactions → details`) in a single query
2. **Schema Reflects Ontology**: If you add new classes or properties, re-sync the triple store and the GraphQL schema updates automatically
3. **GraphiQL Auto-Complete**: The playground provides documentation and auto-complete for all types and fields

### Relationship Depth Control

GraphQL queries support configurable traversal depth for nested relationships:

- **Default depth**: 2 (direct neighbors and their neighbors)
- **Maximum depth**: 5
- **How to set**: Use the **Depth** dropdown in the GraphiQL playground, or include `"depth": N` in the POST request body

Higher depth values allow deeper nested traversal (e.g., `customer → interaction → contract → meter`) but may increase query time.

---

## MCP Server (Databricks Playground)

OntoBricks includes an MCP server that exposes knowledge-graph tools to LLM clients via the [Model Context Protocol](https://modelcontextprotocol.io/). This enables conversational access to your graph viewer from the Databricks Playground, Cursor, Claude Desktop, and other MCP-compatible tools.

### Available Tools

| Tool | Description |
|------|-------------|
| `list_domains` | List the domains with a PUBLISHED version (the MCP serves published contexts only) |
| `select_domain` | Activate a domain for subsequent queries |
| `list_domain_versions` | List registry versions for a domain |
| `get_design_status` | Ontology / metadata / assignment readiness for a domain |
| `list_entity_types` | Overview of entity types, counts, and predicates |
| `describe_entity` | Full-text description of an entity with BFS traversal |
| `get_entity_context` | Linked dataset rows (all linked UC tables/views/metric views), cross-domain bridges, and class actions for a node |
| `invoke_entity_action` | Run a class action: UC function (entity ID as the single argument) or Databricks Job (`job:<id>`) |
| `run_entity_business_rule` | Run an IF-THEN business rule attached to the entity's class and materialise the inferred triples (Builder role) |
| `check_entity_shacl_facets` | Check one entity against the SHACL shapes of its class, its ancestors and the whole graph (pass / fail / not applicable / not evaluated / error, with the values found) |
| `get_graphql_schema` | Auto-generated GraphQL schema (SDL) for the domain |
| `query_graphql` | Execute a GraphQL query with structured results |
| `get_status` | Triple store diagnostic (view, graph, count) |

The first four are **registry-level** — they run before a domain is resolved,
so they are always available. The other seven are **domain-scoped** and each
domain chooses which of them to publish, from its [MCP tab](#mcp-tab).

### Using in Databricks Playground

Playground opens a new MCP session per tool call, so `select_domain` does not
stick. Pass `domain_name` on graph tools, set `MCP_DEFAULT_DOMAIN` on the MCP
app, or publish a single MCP domain. See [docs/mcp.md](mcp.md).

1. Deploy the MCP server as `mcp-ontobricks` (see [Deployment Guide](deployment.md))
2. In your Databricks workspace, navigate to **Playground**
3. Select **mcp-ontobricks** from the MCP Servers list
4. Ask questions like *"What entity types are in the graph viewer?"* or *"Tell me about Jacob Martinez"*

### Enabling Contexts for MCP

Contexts must have the **API / MCP** flag enabled to be visible through the MCP server:

1. Go to **Context > Configuration > Global** tab
2. Toggle **Expose via API & MCP** to ON
3. Save the context

### Tailoring what a context publishes

Exposure is all-or-nothing; what happens next is not. Open **Context >
Configuration > MCP** to choose which of the seven domain-scoped tools the
domain publishes, and whether datasets, bridges and actions are **Preferred**,
**Normal** or **Disabled**. The tool list is recomputed when the client calls
`select_domain`, so changes land without restarting the MCP server, and a tool
hidden by one domain comes back when the agent hops to another.

See the [MCP tab](#mcp-tab) for the full description of each control, and the
[MCP Server documentation](mcp.md) for local usage and client configuration.

---

## Example: HR Domain

### Step 1: Design Ontology (Using Studio)

1. Open **Ontology** → **Design**
2. Create entities:
   - 👤 Person (add attributes: name, email)
   - 👔 Manager (add attributes: managementLevel)
   - 🏢 Department (add attributes: departmentName)
   - 📋 Project (add attributes: projectTitle, budget)
3. Create inheritance:
   - Click the △ button in the toolbar
   - Drag from Person to Manager → Manager inherits name and email from Person
4. Create relationships:
   - Drag from Person to Department → name it "worksIn" (Forward)
   - Drag from Manager to Project → name it "manages" (Forward)
   - Drag from Person to Person → name it "collaboratesWith" (Bidirectional)
5. Use **Auto Layout** to organize the diagram
6. Click **Center** to fit everything in view

### Step 2: Create Mappings (Mapping)

1. Open **Context → Setup → Initialize → Mapping**
2. Click on each entity to configure its mapping:

**Entity Mappings:**
| Class | Table | ID Column |
|-------|-------|-----------|
| Person | person | person_id |
| Department | department | department_id |
| Project | project | project_id |

3. Click on each relationship to configure its mapping:

**Relationship Mappings:**
| Property | SQL Query | Source Col | Target Col |
|----------|-----------|------------|------------|
| worksIn | `SELECT person_id, dept_id FROM person_department` | person_id | dept_id |
| manages | `SELECT manager_id, project_id FROM project_managers` | manager_id | project_id |
| collaboratesWith | `SELECT person1_id, person2_id FROM collaborations` | person1_id | person2_id |

### Step 3: Explore (Knowledge Graph)

1. Go to **Graph** → **Build** and click **Build** to generate triples from your mappings
2. Once synced, click **Triples** to browse all generated triples in a sortable grid
3. Click **Explorer** to explore the graph viewer as an interactive sigma.js WebGL graph
4. Click on any entity node to see its type, label, attributes, and values in the details panel
5. Click **Data Quality** to run automated quality checks against your ontology constraints

---

## Settings Reference

### Lakebase domain objects

**Settings → [Lakebase](https://docs.databricks.com/aws/en/oltp/) → Objects** groups each domain/version's reader view,
`_sync` bulk table, `__overrides` writable companion, `_adj_in`, `_adj_out`,
`_entity_search`, `_entity_search_asserted`, and `_props` tables into one collapsible card. Simulation
sandbox tables (`__sim_<id>`), Explorer overlay views (`__smu_<id>`),
overlay-key companions (`__smp_<id>`), before-picture companions (`__smb_<id>`),
and origin companions (`__smo_<id>`) fold into that same card under
a **Simulations** subsection, keyed by scenario id — they are not listed
as extra domain cards. Each scenario row has **Delete**, which drops that
sandbox, its companions, and its overlay views together (views first). Its count includes every listed storage, index, and
simulation object. Individual **Drop** actions remain available; **Delete
all objects for this domain** removes the whole group, including the four
rebuildable graph-index tables and any simulation sandboxes.

### Lakehouse SQL warehouses and CloudFetch

> **Required role:** Administrator.

**Settings → Lakehouse → [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/)** owns both compute roles:

- **Build SQL Warehouse** — classic or serverless warehouse (never Lakehouse//RT) used for mapping views, materialization, and other writes. Build SQL always uses the Thrift transport; SEA/Kernel is not configurable for this role. You can override the Databricks App `sql-warehouse` resource default from this selector.
- **Query SQL Warehouse** — disabled by default and mirrored from Build. Enable **Use Lakehouse//RT for queries** to choose a distinct warehouse for Knowledge Graph reads. RT warehouses reject `CREATE VIEW` / CTAS, so Build and **Refresh cache** never use the Query warehouse. Disabling the option and applying restores Build for reads. In [Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/), RT reads use the Statement Execution API with `INLINE` JSON results, avoiding Kernel CloudFetch storage downloads. Local development keeps the SQL connector's Kernel path.

**Settings → Databricks → Use CloudFetch** controls whether Thrift SQL clients download result files via CloudFetch. It does not affect Lakehouse//RT: Apps uses `INLINE` Statement Execution results and local development uses Kernel. INLINE responses are capped at 24 MiB; OntoBricks rejects a truncated response rather than displaying an incomplete graph.

Explorer search duration is documented in [Get Started](getting-started.md#sql-warehouses-and-explorer-timing).

### Configuration → UI (Application Branding)

> **Required role:** Administrator. All users see the active branding; only
> admins can change it.

Navigate to **Settings → Configuration → UI** to customise how OntoBricks
presents itself across every page.

Saved values are **instance-wide**: they are written to the registry
`global_config` document (`ui_branding` plus `default_emoji`) and apply to
every user on the next page load. They are not stored in a domain version.

#### What you can configure

| Field | Description | Constraints |
|-------|-------------|-------------|
| **Application title** | The name shown in the navbar, browser tab, and `alt=` text. | 1–60 characters (trimmed, Unicode code points). Default: `OntoBricks`. |
| **Brand icon** | SVG, PNG, JPEG, WebP, or GIF uploaded as the favicon and navbar logo. | Max 1 MB. Default: the built-in OntoBricks logo. |
| **Default entity icon** | Emoji used for new ontology classes. | Any emoji. Default: 📦. Saved immediately when you pick a new icon (no **Save** click). |
| **Primary color** | Hex color (`#RRGGBB`) for buttons, active navigation, focus rings, and highlights. | Any valid 6-digit uppercase hex. Default: `#737373`. |

#### Derived palette

Entering a single primary color automatically generates the full token family:
a dark shade, a darker shade, a light/alpha tint, hover and focus ring values,
and a WCAG-contrast–safe foreground color (`--db-on-primary`) guaranteed to
meet a ≥ 4.5:1 contrast ratio against the chosen primary. Swatches in the UI
preview each derived value before you save.

Semantic status colors (success, warning, danger, info, draft) and all surface,
border, and text colors are **not** affected by this setting — they remain
consistent regardless of the primary you choose.

#### Live preview

Changes to the title, color, or icon take effect immediately in the open
Settings page — you can see how the navbar, buttons, focus ring, tab indicators,
and other primary-colored elements look before committing. The rest of the app
is not yet affected until you save.

**Discard** removes the local preview and restores the last saved values.

#### Saving and resetting

- **Save** writes title, primary color, and logo **atomically** to the registry
  (`ui_branding`). If any field fails validation the save is rejected and
  nothing is written — the existing branding is preserved.
- **Reset icon** (the dedicated button in the Branding card) reverts only the
  icon draft back to the built-in default logo, leaving any unsaved title or
  color edits intact. The icon is not persisted until you click **Save**.
- **Default** restores `OntoBricks`, `#737373`, and the built-in logo as a
  **local preview**, and immediately restores the factory default entity icon
  (📦) in the registry. You must still click **Save** to persist title, color,
  and logo.
- After a successful save, the new branding is applied to every subsequent page
  load with no default-color flash: the server injects the CSS variables before
  any other style loads.

#### Persistence

| Setting | Registry key | When it is written |
|---------|--------------|--------------------|
| Title, color, logo | `global_config.ui_branding` | **Save** |
| Default entity icon | `global_config.default_emoji` | As soon as you change it (or via **Default**) |

The Lakebase registry table is `global_config` (JSONB). Volume-backed
registries store the same object in `.global_config.json`. A restart of the
app does not lose these values.

#### Icon scope

The configured icon appears as:

- the browser favicon (`<link rel="icon">`),
- the navbar brand logo (`#brandLogoImg`),
- the logo shown in the Help modal, KG Chat, and the Ontology Map canvas.

The icon is not resized or cropped server-side; use a square asset for best
results across all sizes.

---

### Configuration → GitHub (repository mirror)

> **Required role:** Administrator.

**Settings → Configuration → GitHub** mirrors every registry domain into **one
GitHub repository per OntoBricks instance**. Lakebase remains the source of
truth; GitHub gives you a reviewable, diffable history plus ready-to-use Turtle
files for external tools. Architecture: [GitHub repository
mirror](architecture.md#github-repository-mirror). Restore details:
[Load from GitHub](advanced_features.md#load-from-github-repository).

The page title and subtitle stay visible while settings load; the form,
info banner, and Test connection toolbar appear after `GET /settings/github`
returns. Save stays disabled until then.

**Setup**

1. Create a repository (an empty one is fine) and a fine-grained personal
   access token (or GitHub App token) limited to it with **Contents: read and
   write**.
2. Store the token in a [Databricks secret](https://docs.databricks.com/aws/en/security/secrets/) and grant the app [service principal](https://docs.databricks.com/aws/en/admin/users-groups/service-principals)
   `READ` on the scope (`databricks secrets put-acl --scope <scope> --principal <app-sp> --permission READ`).
3. In **Settings → Configuration → GitHub** tick **Enable GitHub mirror**
   (the repository fields appear only then). Fill in *Owner*, *Repository*,
   *Branch* (default `main`), an optional *Base path* (sub-folder that holds
   `domains/` and `.ontobricks/`), pick the token *secret scope* / *secret
   name*, optional commit author name/email, then **Save** and **Test
   connection**.

The token is never stored by OntoBricks — only the secret scope/key. For local
development without a secret, the `ONTOBRICKS_GITHUB_TOKEN` environment
variable is used instead (see [Getting started](getting-started.md#optional-configuration)).

**One repository per instance.** *Test connection* writes
`.ontobricks/instance.json` (instance id, workspace host, app name). If the
repository is already claimed by another instance the test fails; tick
**Take over** to claim it deliberately. Untick **Enable GitHub mirror** to
hide the configuration and stop automatic commits without deleting the
repository (saved owner/repo/secret refs are kept). **Push on every save**
only applies while the mirror is enabled.

**What is pushed, and when.** With **Push on every save** on, every registry
write (save, new version, lifecycle change, OBX import, deletion) queues an
asynchronous push; saves made within about two seconds are coalesced into a
single commit (`save(<Domain>/V<n>): by <user>`). A failing push never blocks
the save — the latest outcome is shown under **Last sync**. Deleting a domain
(or its last remaining version) asks whether to also remove `domains/<Domain>/`
from GitHub; leave the box unticked to keep the Git copy. **Sync all now**
rewrites the whole `domains/` tree from the registry in one commit (and
versions `.ontobricks/global_config.json` with non-secret instance defaults).
Published versions are tagged `<Domain>/V<n>`. There is no `git` clone on the
app host: commits go through the GitHub Git Data API.

**History in the Audit trail.** Every push that produced a commit (or a
warning) is logged on the **GitHub** tab of **Context → Governance → Audit trail**, per
version: who triggered it, a link to the commit, the release tag for published
versions, and any OWL / R2RML / SHACL generation warnings. Failed pushes are
logged there too with the error. Pushes that change nothing are not logged.

**Repository layout**

```text
README.md                              # generated index of domains/versions
.ontobricks/
  instance.json                        # instance claim
  global_config.json                   # non-secret instance defaults (Sync all)
domains/<Domain>/
  domain.json                          # summary: name, description, versions
  README.md                            # readable summary: base URI, classes, version links
  versions/V<n>/
    manifest.json                      # status, layout format, sha256 per file
    info.json                          # domain options (LLM endpoint, MCP, graph backend, ...)
    ontology/ontology.json             # classes, properties, groups, base URI, ...
    ontology/constraints.json | axioms.json | expressions.json | shacl_shapes.json
    ontology/rules/if_then.json | sparql.json | cohort.json
    ontology/<Domain>.owl.ttl          # OWL ontology (Turtle, generated)
    ontology/shacl.ttl                 # SHACL shapes (Turtle, when shapes exist)
    mapping/assignment.json            # entity / relationship mappings
    mapping/<Domain>.r2rml.ttl         # R2RML mapping (Turtle, when mappings exist)
    layout/design.json                 # current view + view index
    layout/views/<View>.json           # one file per design canvas view
    layout/map.json                    # map layout
    metadata/tables.json               # imported Unity Catalog tables
```

The JSON files are the source of truth; the `.ttl` files are regenerated on
every push so they always match the JSON in the same commit.

**Restore / migrate.** **Registry → Browse → Import → Load from GitHub
repository** rebuilds the domains from the repository JSON files and opens the
usual import preview (Skip / Add missing versions / Rename). Turtle files are ignored on
import. The repository must already be configured and claimed in Settings.

## Troubleshooting

### Connection Issues

**Problem**: "Connection failed" error

**Solutions**:
- Verify Databricks host URL is correct (include `https://`)
- Check token has not expired
- Ensure [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/) is running
- Verify network connectivity

### No Tables Showing

**Problem**: Empty table list in mapping modal

**Solutions**:
- Verify catalog and schema names are correct
- Check permissions on the schema
- Ensure tables exist in the schema

### GitHub mirror

**Problem**: *Test connection* fails or Last sync stays on error

**Solutions**:
- Confirm the token has **Contents: read and write** on that repository
- Confirm the [Databricks secret](https://docs.databricks.com/aws/en/security/secrets/) scope/key (or `ONTOBRICKS_GITHUB_TOKEN` locally)
- If the repository is claimed by another instance, tick **Take over** only if
  you intend to reuse it
- A GitHub outage never fails a registry save; retry **Sync all now** after
  the API is reachable

### Query Test Fails

**Problem**: SQL query test returns error

**Solutions**:
- Check SQL syntax
- Verify table and column names
- Ensure you have SELECT permissions
- Only SELECT queries are allowed

### Empty Graph Viewer

**Problem**: Graph shows no nodes or edges

**Solutions**:
- Ensure the triple store has been synchronized (check Triples section)
- Verify relationships exist in data
- Click "Fit to View" button
- Click the reload button to re-render the graph
- Check browser console for errors

### Mapping Validation Fails

**Problem**: Error when validating mappings

**Solutions**:
- Ensure all ontology classes are mapped (via Context → Setup → Initialize → Mapping / Status)
- Check all object properties have relationship mappings
- Verify all entity attributes are assigned to SQL columns (check for orange indicators in Studio view)
- Use Auto-Map → Re-Assign Missing Attributes to fix incomplete attribute mappings
- Verify table and column names match

### Lakebase Graph Empty After Restart

**Problem**: Triples are missing from the Graph DB after the App restarts

**Solutions**:
- [Lakebase Postgres](https://docs.databricks.com/aws/en/oltp/) is the source of truth for the graph engine — verify the App is bound to the Lakebase instance (`PGHOST` / `PGDATABASE` env vars set by the Apps runtime)
- If the Lakebase instance was paused or scaled to zero, the connection layer retries on `SQLSTATE 57P03`. Wait a few seconds and re-trigger the build.
- Re-run the Knowledge Graph sync — the build is idempotent (`INSERT … ON CONFLICT DO NOTHING`)
- For `managed_synced` mode, check the Lakeflow synced-table status under **Settings → Back end**

### Design Changes Not Saving

**Problem**: Changes in Design view are not persisted

**Solutions**:
- Wait for the "Saving..." indicator to complete
- Check browser console for errors
- Ensure you have network connectivity
- Try refreshing the page

### Relationship Direction Issues

**Problem**: Direction not displaying correctly

**Solutions**:
- Click the direction button (→/←/↔) to cycle through options
- Verify the direction is set in both Design and Relationships views
- Check that source and target entities are correctly identified

---

## Keyboard Shortcuts

| Shortcut | Action |
|----------|--------|
| Ctrl/Cmd + S | Save domain |
| Ctrl/Cmd + K | Focus sidebar search (if available) |
| ? | Show / hide the keyboard shortcuts overlay |
| Ctrl/Cmd + Enter | Confirm action |
| Tab | Navigate between form fields |
| Enter | Submit form / confirm dialog |
| Escape | Close modal or shortcut overlay |

### Navigation

- **Deep-linked sections**: Sidebar section changes update the URL (`?section=<id>`), so you can bookmark or share a specific section. Browser Back/Forward navigates between previously visited sections.
- **Context identity target**: The contextual identity launcher (context name + version badge) lives in the L2 rail. Clicking it opens the workspace map.
- **App switcher**: The 9-dot control left of Close opens Context, Ontology, Graph, Intelligence, and (for admins) Settings. Each option always lands on that workspace's Home page.
- **Workspace map launcher**: Clicking the context name opens a four-column menu directory for Context, Ontology, Graph, and Intelligence actions (including Home).
- **Workspace active state**: The current workspace row in the app switcher is marked `aria-current="page"` with a check.
- **Mobile icon state**: On narrow screens, workspace and action labels are visually hidden and controls remain as titled icons with keyboard focus support.

---

## Support

- Review the [Architecture](architecture.md) documentation
- Check the [API Reference](api.md)
- See [Deployment Guide](deployment.md) for production setup
- Check sample data in the `data/` folder


---

## Automated triple-store pipeline (merged)

## Automated Triple Store Creation

This guide walks you through creating a fully populated **graph viewer triple store** from scratch using OntoBricks' automated features. With LLM-powered ontology generation, automatic data mapping, and one-click synchronization, you can go from raw Databricks tables to a queryable triple store in minutes.

---

### Prerequisites

Before you start, make sure you have:

- A **Databricks workspace** with tables in [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
- A **[SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/)** (Serverless or Classic)
- An executable **Unity [AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/) model service** or a legacy **Databricks
  [Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/) endpoint** for LLM features. You can instead save **No LLM**
  and still import metadata, design the ontology, map SQL by hand, and build
  the graph; Wizard, Auto-Map, Assistant, Graph Chat, and Interpret stay
  unavailable until you select a model.
- A **Personal Access Token** with permissions to read tables and execute queries

---

### Overview

The automated pipeline follows these steps:

```
Step 1: Configure connection
        │
Step 2: Set up domain (LLM target, triple store table)
        │
Step 3: Import table metadata from Unity Catalog
        │
Step 4: Generate ontology with the Wizard (LLM-powered)
        │
Step 5: Auto-Map data mappings (LLM-powered)
        │
Step 6: Synchronize to the triple store
        │
Step 7: Validate with quality checks
        │
        ▼
   Knowledge graph ready
```

---

### Step 1: Configure Databricks Connection

Navigate to **Settings** from the User dropdown (admins only), or open `/settings`.

1. Enter your **Databricks Host** URL (e.g., `https://your-workspace.cloud.databricks.com`).
2. Enter your **Personal Access Token**.
3. Click **Test Connection** to verify connectivity.
4. Select a **SQL Warehouse** from the dropdown list.
5. Click **Save**.

The connection status indicator in the navbar should turn green.

---

### Step 2: Set Up the Context

Navigate to **Context** in the top navbar, then open the **Configuration** sidebar section.

1. Enter a **Context Name** (e.g., `CustomerAnalytics`).
2. Set the **Base URI** for your ontology (e.g., `https://ontobricks.com/ontology/`). This is the namespace for all generated RDF resources.
3. Open the **LLM** tab, click **Browse**, search the AI Gateway and legacy
   Model Serving groups, and select the model used for ontology generation,
   the Studio assistant, auto-mapping, and the other in-app agents.
4. Configure the **Triple Store Table**: select a catalog, schema, and table name where triples will be stored (e.g., `my_catalog.my_schema.triples`). The table will be created automatically during sync.

---

### Step 3: Import Table Metadata

Navigate to **Context → Metadata → Unity Catalog** in the sidebar.

This step tells OntoBricks about the Databricks tables you want to model in your ontology.

1. Click **Add Data Asset**. A single **Add Data Assets from Unity Catalog** dialog opens.
2. Select a **Catalog** from the dropdown, then a **Schema**. The tables of that schema are listed in the same dialog as soon as the schema is selected. Use **Refresh** to reload catalogs, schemas and the table list from Unity Catalog.
3. **Check the new tables** you want to include (already-loaded assets have no checkbox). Use "Select All", "Select New Only", or the filter box as needed.
4. Click **Add N assets**. The load runs in the background and its progress is shown on the page.

Imports are capped at **40 data assets** by default (tables, views, and metric views combined). Admins change the cap under **Settings → Global → Data assets import limit** (1–500). If the schema has more assets than remaining slots, extras are skipped until you raise the limit or remove existing assets.

OntoBricks fetches column names, types, and comments from Unity Catalog for each selected table. This metadata is used by the Wizard and Auto-Map features to understand your data structure. The **Loaded Unity Catalog Assets** list paints first; the **Rights** column (service-principal SELECT) is filled in the background afterward so the page stays responsive.

> **Tip**: Include all tables that are relevant to the domain you want to model. The more context the LLM has, the better the ontology and mappings will be.

#### Refreshing metadata (Update from UC)

**Update from UC** re-reads the schema of the selected tables (or all of them
when nothing is checked). Because the merge replaces the stored column list
outright and cannot be undone, the changes are shown for review before they are
applied:

- A **Review Metadata Changes** dialog lists, per table, the columns that were
  added, removed, or had their data type change, along with a count of the
  unchanged ones.
- **Apply Changes** writes the refresh to the domain; **Discard** throws it away
  and leaves the stored metadata exactly as it was.
- When Unity Catalog reports no column changes the refresh is applied silently —
  the dialog only appears when there is something to decide.
- If any column was dropped, the dialog warns that mappings bound to it will
  break, so run **Context → Setup → Initialize → Diagnostics** afterwards.

Your own column comments survive a refresh: a comment you typed in OntoBricks is
carried over whenever the column still exists upstream.

#### Updating mapping data-source locations

After changing a table's catalog or schema, click **Update Mappings** to rewrite
matching entity and relationship mappings with the current
`catalog.schema.table` locations. OntoBricks saves the updated domain to the
registry automatically before reporting success.

#### Removing data sources

Removing a table (**Remove Tables**, or **Clear Data Assets** for all of them)
is checked against the mappings first. If any entity or relationship still reads
from a table you are about to remove, a **Data Assets Still In Use** dialog
lists each affected table together with the mappings that reference it — for
example `Entity: Customer` or `Rel: buys (source)`. References buried inside a
mapping's custom SQL are detected too.

You can still confirm the removal: the guard informs rather than blocks, matching
**Unmap all** and **Clear metadata**. When you proceed, the generated R2RML and
SQL are cleared, because they would otherwise describe a table the domain no
longer knows about.

---

### Step 4: Generate the Ontology with the Wizard

Navigate to **Ontology** in the top navbar, then open **Generate** in the sidebar.

The Wizard uses the LLM saved in **Context → Configuration → AI** and the
imported metadata to design an ontology, across three steps — **Configure &
Detect**, **Review Entities**, **Complete** — shown as a stepper at the top
of the section. You can navigate away at any point; the in-progress draft
resumes exactly where you left it on your next visit.

**1. Configure & Detect**

1. You'll see the list of tables, views, and **metric views** loaded from
   metadata (metric views show a **Metric View** badge). **Check the sources**
   you want the LLM to consider. For a metric view, detection uses
   **dimension** columns as entity evidence and does not propose classes named
   after **measures**.
2. **(Optional)** Click a **Quick Template** button to pre-fill domain-specific guidelines:
   - **CRM** — customers, contacts, accounts, opportunities
   - **E-Commerce** — products, categories, orders, payments
   - **IoT** — devices, sensors, measurements, locations
   - **Healthcare** — patients, providers, appointments, diagnoses
   - **Energy** — energy-sector customer relationship management
3. Review or edit the **guidelines** text area. You can add specific instructions like "Create a Customer entity with relationships to Contract and Invoice."
4. Click **Detect Entities**. This stage only proposes entities;
   relationships and attributes are inferred after review. It runs as a
   background task, and the progress overlay shows detected entities one by
   one while you can navigate elsewhere.

**2. Review Entities**

Once detection finishes, the wizard moves to Review automatically. Entities
already in your ontology appear as locked, read-only Entity cards. Every
detected candidate is **included by default**. Existing entities and new
candidates use responsive card grids; candidates show in one column on
mobile, two at medium widths, and three on wide pages. For each candidate
you can edit its label, description, evidence, and alternate labels, or
exclude/remove it. You can also add a candidate manually. Edits save
immediately; **Continue to Complete** stays disabled until at least one
entity remains.

**3. Complete**

Click **Continue to Complete** to infer relations, attributes, and axioms
(strictly in that order) and merge the result into your ontology — this is
append-only and never renames or deletes anything already present. Inverse
pairs that mean the same thing (for example `handles` and `handled`
between the same two entities) are collapsed to the active-voice
direction. If a
step fails or is interrupted, **Retry** resumes from the first incomplete
step. On success, the domain switches to the **Model** view automatically
to show the updated ontology with entities, relationships, and inheritance
links.

> **Tip**: You can edit the merged ontology afterwards — add or remove entities, rename relationships, set icons, adjust attributes.

---

### Step 5: Auto-Map Data Mappings

Open **Context → Setup → Initialize → Mapping** (or **Status**) and click **Auto-Map** in the toolbar, or use the Auto-Map button on the Informations tab when mappings are not ready.

Auto-Map uses the LLM to automatically generate SQL queries that map each ontology entity and relationship to your Databricks tables.

1. Review the list of **unmapped entities** and **unmapped relationships**.
2. Click **Start Auto-Map**.
3. OntoBricks processes each entity and relationship:
   - Sends the entity name, attributes, and metadata context to the LLM
   - The LLM generates a SQL query (SELECT statement)
   - The SQL is validated by executing it against the SQL warehouse
   - Column mappings are inferred (ID, Label, and attribute columns)
4. A progress bar shows the mapping progress.
5. When complete, review the results — successfully mapped items show in green.
6. Click **Apply All** to save all mappings to the domain.

You can verify individual mappings by switching to the **Studio** view:
- **Green** nodes = fully assigned (all attributes mapped)
- **Orange** nodes = partially assigned (some attributes missing)
- **Red** nodes = unassigned

> **Tip**: If some entities remain unassigned or partially assigned, you can click on them in the Studio view to manually edit or regenerate their SQL mapping.

---

### Step 6: Initialize the Graph, then Serve It

> **Initialize vs Serve.** **Context → Setup → Initialize** (formerly *Prepare* / *Build*)
> always initializes the graph **virtually** in the Lakehouse: governed views over
> your mapped tables, no copy, live data, using the Lakehouse//RT query
> warehouse when configured. There is no search cache before serving.
> **Context Backend** is where you pick the backend that receives the published
> graph — **Lakehouse** (virtual by default, with an optional *Materialize into a
> Delta table* switch), **Lakebase** or **Neo4j** — and the search cache. The
> graph is served when the version is published, and **Refresh serve** re-serves
> it later. Ontology-only contexts (`none`) have no graph to prepare or serve.

Navigate to **Graph** in the top navbar. The **Explorer** section opens by default.

Before syncing, OntoBricks validates readiness:
- **Ontology**: At least one entity with a valid URI
- **Entity Mappings**: All entities have SQL assignments
- **Relationship Mappings**: All relationships have SQL assignments

If all checks pass:

1. Click **Synchronize**.
2. OntoBricks:
   - Generates R2RML mappings from your entity and relationship assignments
   - Translates the mappings into Spark SQL queries
   - Executes the queries against your SQL warehouse
   - Creates the triple store table (Delta format) with columns: `subject`, `predicate`, `object`
   - Inserts all generated triples
3. A progress indicator shows the sync status.
4. When complete, you'll see the **triple count** and **last updated timestamp**.

#### Build progress and logs

During a Lakehouse build, the log card displays the ordered stage names and
updates each row with live elapsed time while the stage is running. Completed
stages keep their final duration, and the footer shows the total build duration
for the full run. Use **Export** to download the build log as a text file for
audit trails or troubleshooting, and **Hide** to collapse the card without
stopping the underlying task. Monitoring starts immediately, refreshes rapidly
through the short setup stages, and slows during the long adjacency build so
each row reflects the latest server state without overlapping requests.
When the page first opens, the Initialize panel shows only a spinner until its
Lakehouse information is ready. If that request fails, use **Retry** from the
error state; build information and actions remain hidden until loading succeeds.

> **Triple Store Backend**: OntoBricks always initializes a virtual Delta view in Unity Catalog (governance + lineage). The published graph is then served from the domain's serve backend ([Lakebase Postgres](https://docs.databricks.com/aws/en/oltp/), Lakehouse, or Neo4j). The backend is chosen **per domain** under **Context Backend** (engine *connection* settings live under **Settings → Back end**).

---

### Step 7: Validate with Quality Checks

Still in the **Graph** section, open **Data Quality** in the sidebar.

Quality checks validate the triple store against your ontology using two complementary systems:

#### Legacy Constraint Checks
These check OWL property constraints defined in the ontology:

| Check | What It Validates |
|-------|-------------------|
| **Cardinality** | Min/max/exact property counts per entity |
| **Functional** | At most one value per subject for a property |
| **Inverse Functional** | At most one subject per object for a property |
| **Symmetric** | If A→B exists, B→A must also exist |
| **Asymmetric** | No symmetric pairs allowed |
| **Irreflexive** | No self-referencing triples |
| **Require Labels** | All entities have rdfs:label |
| **No Orphans** | No entities with only type and label |

#### SHACL Data Quality Shapes
Define fine-grained rules using the W3C SHACL standard (Ontology > Data Quality sidebar):

| Shape Type | What It Validates |
|------------|-------------------|
| **sh:minCount / sh:maxCount** | Required fields, exact cardinality |
| **sh:datatype** | Value type (integer, date, boolean, string) |
| **sh:pattern** | Regex pattern matching |
| **sh:hasValue** | Required specific values |
| **sh:class** | Object must be of a specific type |
| **sh:sparql** | Custom SPARQL-based rules (e.g., no orphans, unique IDs) |

SHACL shapes are compiled to **Spark SQL** and executed on the SQL warehouse against the triple-store VIEW, whatever graph engine the domain uses. Results show violations, pass rates, and per-entity details.

1. Click **Run All Checks** to execute all applicable checks, or run individual checks.

2. Results show pass/fail for each check with details on any violations.
3. Use the results to identify data quality issues in your source tables or ontology design.

---

### Step 7b: Run Reasoning (Optional)

Still in the **Graph** section, open **Inference** in the sidebar.

Reasoning discovers new facts (inferred triples) from your ontology rules:

1. Select the reasoning **phases** to run:
   - **T-Box (OWL 2 RL)**: Infers class hierarchies, property inheritance, and domain/range constraints
   - **IF-THEN Rules**: Executes your custom business rules (e.g., "if Person hasParent Parent and Parent hasParent Grandparent, then Person hasGrandparent Grandparent")
   - **Structural**: Applies transitivity, symmetry, and inverse expansion from the ontology's property characteristics and axioms
2. Optionally enable **Materialization** to write inferred triples back to the triple store
3. Click **Start Reasoning**
4. Review the inferred triples — each shows the source rule and reasoning phase

> **Note**: Reasoning is most effective when you have IF-THEN rules defined (Ontology > Business Rules) and a rich ontology with property characteristics.

---

### Step 8: Explore Your Graph Viewer

After sync, you can explore the triple store:

#### Graph Explorer
Open **Explorer** in the sidebar to explore the graph viewer interactively:
- **Find** specific entities by name, type, or URI — matching entities and their neighbors are highlighted
- **Find Path** highlights the shortest undirected path(s) between two entities already on the canvas (including through group/cluster super-nodes). Open it from the header or empty-canvas menu, or right-click an entity: **Find path (From)** opens the dialog with that entity as source; **Find path (To)** highlights immediately (Search seed → clicked entity, no dialog). Click a node or empty canvas to clear the highlight.
- **Search** by name, class, synonym or URI, with relationship depth and optional entity type and match filters
- **Cap expansion** with the max-entities control (default 5 000, up to 20 000). The server uses the value you pick, including in [Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/).
- **Navigate** relationships — click an entity to see its attributes, values, and connected entities in the detail panel
- **Graph** chooses the live asserted graph, the live inferred graph, or one ready simulation sandbox per scenario. Opening Explorer from the sidebar always selects **Overridden Graph**; an inbound link (for example Results → Explorer with `?simulation=`) keeps that sandbox.
- **View** opens canvas help: entity and relationship labels, hide orphans, and quality rings
- **Groups toggle** (toolbar, same control as Ontology → Studio) collapses or expands every ontology group on the canvas. Groups start **expanded** when the Explorer opens. A collapsed group is one node, labelled with the group name and the number of its entities on the canvas. Double-click it to show those entities, and double-click one of them to collapse the group again. The Groups popup and empty-canvas menu still list the same expand/collapse-all actions.

---

### Complete Workflow Summary

| Step | Where | Action | Automated? |
|------|-------|--------|------------|
| 1 | Settings | Configure Databricks connection | Manual (one-time) |
| 2 | Context > Configuration | Set LLM target and triple store table | Manual (one-time) |
| 3 | Context → Metadata → Unity Catalog | Import table metadata from Unity Catalog | One click |
| 4 | Ontology > Generate | Detect → review → complete ontology from metadata using LLM | Detect + Continue |
| 5 | Mapping > Auto-Map | Auto-map entities and relationships to SQL | One click |
| 6 | Knowledge Graph > Build | Synchronize to triple store | One click |
| 7 | Knowledge Graph > Data Quality | Run quality checks | One click |

After the initial one-time configuration (steps 1–2), the entire pipeline from metadata to triple store is a handful of clicks: Import Metadata, Detect Entities, Continue to Complete, Auto-Map, Synchronize.

---

### Tips for Best Results

- **Table and column naming**: The LLM performs best when table and column names are descriptive. If your tables use cryptic names, add **comments** in Unity Catalog before importing metadata.
- **Start with a template**: Use one of the Wizard quick-templates (CRM, IoT, etc.) if your domain matches — it provides better guidelines for the LLM.
- **Review before syncing**: After auto-map, quickly review the Studio view. Fix any red or orange nodes before synchronizing.
- **Iterate**: The pipeline is not a one-shot process. You can re-generate the ontology, re-run auto-map, or manually adjust individual mappings at any time.
- **Save your domain**: After achieving a good result, save the domain to the Lakebase registry (**Save** in the domain sub-navigation) so you can reload it later.

---

### REST API — Programmatic Pipeline

The full pipeline is also available via REST API for automation or CI/CD integration:

```bash
## Step 3: Import metadata
curl -X POST /domain/metadata/initialize-async \
  -d '{"catalog": "my_catalog", "schema": "my_schema", "tables": ["t1", "t2"]}'

## Step 4: Generate ontology (three-stage: detect -> review -> complete)
## 4a. Detect candidate entities (async; returns a task_id)
curl -X POST /ontology/wizard/generate/detect \
  -d '{"metadata": {...}, "guidelines": "...", "options": {...}}'

## 4b. Review the draft (sync) — edit/add/remove/include/exclude candidates
curl -X GET /ontology/wizard/generate/draft
curl -X POST /ontology/wizard/generate/draft/update \
  -d '{"revision": 1, "op": "exclude", "entity_id": "cand-abc123"}'

## 4c. Complete (relations -> attributes -> axioms) and merge (async)
curl -X POST /ontology/wizard/generate/complete \
  -d '{"options": {...}}'

## Step 4d: Apply an independently authored ontology (optional; separate from Generate)
curl -X POST /ontology/import-owl \
  -d '{"content": "<turtle content>"}'

## Step 5: Auto-Map
curl -X POST /mapping/auto-assign/start \
  -d '{"entities": [...], "relationships": [...], "schema_context": {...}}'

## Step 6: Sync
curl -X POST /dtwin/sync/start \
  -d '{"triplestore_table": "catalog.schema.table", "drop_existing": true}'

## Step 7: Quality checks
curl -X POST /dtwin/quality/start \
  -d '{"triplestore_table": "catalog.schema.table"}'
```

Async endpoints return a `task_id`. Poll `GET /tasks/{task_id}/status` for progress and results.

---

### Programmatic & MCP Access

After your graph viewer is built, it can be queried programmatically:

- **Knowledge Graph API** (`/api/v1/digitaltwin/`): Stateless REST endpoints for triple store status, entity search, ontology retrieval, and more. See [External API](api.md).
- **GraphQL API** (`/graphql/{domain_name}`): Auto-generated typed schema with nested relationship traversal. See [External API](api.md#graphql-api).
- **MCP Server**: Expose your graph viewer to the Databricks Playground and LLM clients. See [MCP Server](mcp.md).

---

## Ontology import (merged)

## Importing Ontologies

OntoBricks supports multiple ways to create or bootstrap an ontology: from scratch using the visual designer, from OWL/RDFS files, or by importing industry-standard ontologies. This page covers every import method available in the **Ontology > Import** section.

---

### Import Methods at a Glance

| Method | Source | Formats | Use Case |
|--------|--------|---------|----------|
| **OWL** | Local file or [Unity Catalog Volume](https://docs.databricks.com/aws/en/volumes/) | `.ttl`, `.owl`, `.rdf`, `.xml`, `.jsonld`, `.json` | Load an existing OWL ontology (Turtle, RDF/XML, or JSON-LD) |
| **RDFS** | Local file or [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) Volume | `.ttl`, `.rdf`, `.xml`, `.rdfs`, `.n3`, `.nt`, `.jsonld` | Load an RDF Schema |
| **FIBO** | EDM Council spec server | RDF/XML, Turtle | Financial industry ontology |
| **CDISC** | PhUSE GitHub repository | RDF/XML, Turtle | Clinical data standards |
| **IOF** | IOF GitHub repository | RDF/XML | Digital manufacturing ontology |

All imports merge the fetched content, parse it, and store the result in the current domain session. You can continue editing entities, relationships, and attributes after import.

---

### OWL Import

Import an ontology written in the **Web Ontology Language (OWL)**.

#### From a Local File

1. Open **Ontology > Import > OWL**.
2. Click **Choose File** and select an OWL file (`.ttl`, `.owl`, `.rdf`, `.xml`, `.jsonld`, `.json`).
3. Click **Import**.
4. OntoBricks parses the file (Turtle, RDF/XML, or JSON-LD) and loads all classes, properties, constraints, IF-THEN rules, and axioms.

OntoBricks keeps the ontology IRI and label from the file, full IRIs for
external `rdfs:subClassOf`, domain, and range references, language tags on
labels, and extra annotations on the ontology, classes, and properties. These
annotations include SKOS, DCTERMS, PROV, `owl:versionInfo`, and any other
non-consumed predicate. The extra triples are restored on OWL export, but they
are not shown or edited in Studio. Deleting a class drops its leftover
triples. Renaming a class local name so that its IRI changes also drops extras
stored against the old IRI on export.

The exported ontology preserves the RDF meaning of this metadata, but the
original Turtle text is not bit-preserved: comment layout, whitespace, and
prefix order may change.

#### From Unity Catalog

1. In the same OWL tab, switch to the **Unity Catalog** sub-tab.
2. Select a **Catalog**, **Schema**, and **Volume** from the dropdown lists.
3. OntoBricks lists the OWL files found in the volume.
4. Select a file and click **Load**.

---

### RDFS Import

Import an **RDF Schema** file. RDFS provides a lighter vocabulary than OWL — class hierarchies and property definitions are supported.

1. Open **Ontology > Import > RDFS**.
2. Choose a local file or a Unity Catalog Volume file (`.ttl`, `.rdf`, `.xml`, `.rdfs`, `.n3`, `.nt`).
3. Click **Import**.

---

### FIBO — Financial Industry Business Ontology

[FIBO](https://spec.edmcouncil.org/fibo/) is developed by the **EDM Council** and provides a comprehensive ontology for the financial industry: entities, instruments, products, business processes, and regulatory concepts.

#### Available Domains

| Domain | Key | Required | Description |
|--------|-----|----------|-------------|
| **Foundations** | FND | Yes (auto-included) | Core concepts: parties, agreements, relations, dates, organizations, accounting |
| **Business Entities** | BE | No | Legal entities, corporations, partnerships, government bodies, ownership structures |
| **Financial Business & Commerce** | FBC | No | Financial products, services, intermediaries, markets, instruments |
| **Loans** | LOAN | No | Loan products, applications, mortgages, real estate lending |
| **Securities** | SEC | No | Equities, bonds, debt instruments, investment funds |
| **Derivatives** | DER | No | Options, futures, swaps, commodity and currency contracts |

#### How to Import

1. Open **Ontology > Import > FIBO**.
2. Check the domains you want. **Foundations (FND)** is always included because all other domains depend on it.
3. Click **Import**.
4. OntoBricks fetches the modules from `spec.edmcouncil.org`, merges them with RDFLib, and parses the result.
5. A summary notification shows the number of classes and properties imported.

#### Source

Modules are downloaded from the EDM Council specification server:

```
https://spec.edmcouncil.org/fibo/ontology/master/latest/
```

---

### CDISC — Clinical Data Interchange Standards

[CDISC](https://www.cdisc.org/) standards define data models for clinical research. OntoBricks imports the RDF representations published by the [PhUSE](https://github.com/phuse-org/rdf.cdisc.org) working group.

#### Available Standards

| Standard | Key | Required | Description |
|----------|-----|----------|-------------|
| **Schemas** | SCHEMAS | Yes (auto-included) | Meta-Model (ISO 11179), CT Schema, CDISC Schema — the foundational layer |
| **SDTM** | SDTM | No | Study Data Tabulation Model (v1.2, v1.3, IG 3.1.2, IG 3.1.3) |
| **CDASH** | CDASH | No | Clinical Data Acquisition Standards Harmonization (v1.1) |
| **SEND** | SEND | No | Standard for Exchange of Nonclinical Data (IG 3.0) |
| **ADaM** | ADaM | No | Analysis Data Model (v2.1, IG 1.0) |

#### How to Import

1. Open **Ontology > Import > CDISC**.
2. Check the standards you want. **Schemas** is always included.
3. Click **Import**.
4. OntoBricks fetches the modules from GitHub, merges them, and applies a custom mapper that translates CDISC-specific constructs (DomainContext, Domain, Dataset, DataElement) into OWL classes and properties.

#### Source

Modules are downloaded from the PhUSE GitHub repository:

```
https://github.com/phuse-org/rdf.cdisc.org
```

#### Note on CDISC Mapping

When CDISC standard data (SDTM, CDASH, etc.) is imported, OntoBricks uses a specialized mapper rather than the generic OWL parser:

- **DomainContext** entries become top-level OWL classes.
- **Domain** / **Dataset** entries become OWL classes grouped under their context.
- **DataElement** entries become data properties attached to their parent domain.

This produces a more meaningful ontology structure than a raw RDF parse.

---

### IOF — Industrial Ontologies Foundry

[IOF](https://www.industrialontologies.org/) is developed by **OAGi** and provides ontologies for digital manufacturing. All IOF ontologies are built on **BFO (Basic Formal Ontology)**.

#### Available Domains

| Domain | Key | Required | Description |
|--------|-----|----------|-------------|
| **Core** | CORE | Yes (auto-included) | Common manufacturing concepts: agents, processes, capabilities, organizations, products, business functions |
| **Maintenance** | MAINTENANCE | No | Maintenance management, procedures, asset failure analysis, FMEA |
| **Supply Chain** | SUPPLYCHAIN | No | Procurement, transportation, warehousing, distribution, logistics |

#### How to Import

1. Open **Ontology > Import > IOF**.
2. Check the domains you want. **Core** is always included because all domain ontologies depend on it.
3. Click **Import**.
4. OntoBricks fetches the RDF modules from GitHub, merges them with RDFLib, and parses the result.
5. A post-processing step extracts relationships from OWL restrictions and resolves BFO property labels to human-readable names.

#### Source

Modules are downloaded from the IOF GitHub repository:

```
https://github.com/iofoundry/ontology
```

#### Note on BFO-Based Ontologies

IOF ontologies define most class-to-class relationships through **OWL restrictions** (`owl:someValuesFrom` / `owl:allValuesFrom` inside `rdfs:subClassOf`) rather than explicit `rdfs:domain` / `rdfs:range` on properties. OntoBricks includes a dedicated extraction step that:

1. Scans `rdfs:subClassOf` and `owl:equivalentClass` axioms for restriction patterns.
2. Resolves opaque BFO property URIs (e.g., `BFO_0000057`) to readable labels (e.g., `hasParticipantAtSomeTime`) using graph labels and a built-in dictionary.
3. Filters out relationships whose endpoints reference external BFO classes not present in the import.

This ensures the ontology model displays accurate, readable relationships.

---

### REST API Endpoints

All import operations are also available through the REST API.

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/ontology/parse-owl` | Parse OWL content (body: `{"content": "..."}`) |
| `POST` | `/ontology/parse-rdfs` | Parse RDFS content (body: `{"content": "..."}`) |
| `GET` | `/ontology/list-owl-files` | List OWL files in a UC Volume (params: `catalog`, `schema`, `volume`) |
| `POST` | `/ontology/load-owl-file` | Load an OWL file from UC (body: `catalog`, `schema`, `volume`, `filename`) |
| `GET` | `/ontology/{kind}-catalog` | Get an industry ontology catalog (`kind` = `fibo`, `cdisc`, or `iof`) |
| `POST` | `/ontology/import-{kind}` | Import an industry ontology (`kind` = `fibo`, `cdisc`, or `iof`; body: `{"domains": [...]}`) |

See the [API Reference](api.md) for complete request/response details.

---

### Common Import Workflow

Regardless of the method, the import workflow follows the same pattern:

```
Select source & options
        │
        ▼
Fetch modules (concurrently for standards)
        │
        ▼
Merge into a single RDFLib graph
        │
        ▼
Serialize to Turtle
        │
        ▼
Parse with OWL/RDFS parser
        │
        ▼
Post-processing (filtering, restriction extraction, label resolution)
        │
        ▼
Store in domain session
        │
        ▼
UI refreshes (entities, relationships, map)
```

After import you can:

- **Edit** entities, relationships, and attributes in the visual designer or form views.
- **Add** new entities or relationships on top of the imported ontology.
- **Map** entities to Databricks tables in the Mapping section.
- **Export** the combined ontology as OWL/Turtle.

---

### Tips

- **Start small**: When importing a large standard like FIBO, start with the required foundation module and one domain to evaluate the result before adding more.
- **Network access**: Industry-standard imports require outbound internet access to fetch modules from their public repositories. If running in [Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/) with restricted egress, download the files manually and use the OWL file import instead.
- **Incremental import**: Each import replaces the current ontology. If you need to combine multiple standards, export after each import and merge the OWL files externally.
- **Layout reset**: After importing a large ontology, use **Auto-Layout** in the **Ontology Studio** view to arrange entities automatically.

---

## Feature inventory

### Ontology Design
- **Ontology Studio (menu)**: Primary visual ontology workspace under **Ontology → Studio** — D3 canvas, toolbar, and floating AI Assistant (the sidebar label is *Studio*, not “Model”). The assistant uses the LLM saved in **Context → Configuration → AI** (Unity [AI Gateway](https://docs.databricks.com/aws/en/ai-gateway/) or [Model Serving](https://docs.databricks.com/aws/en/machine-learning/model-serving/)); it is unavailable when **No LLM** is selected.
- **Visual Ontology Editor**: Drag-and-drop canvas to create entities, relationships, and inheritance hierarchies with icons and attributes.
- **Class Hierarchies**: Define rdfs:subClassOf relationships with automatic property inheritance from parent to child entities.
- **Business Rules — Simple & Complex**: Two paradigms under **Business Rules**. **Simple** rules are IF/THEN inference rules authored in a **graphical D3-based editor** — fullscreen modal with IF/THEN atom builders, ontology-aware context menu, and a collapsible **Show SHACL code** pane with the live generated SHACL-AF; they run as SHACL-AF. A header **SHACL** button opens a modal (mirroring Data Quality’s SHACL) to view and export the generated SHACL-AF rules (read-only, one-directional). **Complex** rules are user-authored SPARQL `CONSTRUCT` queries that infer new triples from graph patterns.
- **OWL Constraints**: Define cardinality, value restrictions, and property characteristics (functional, transitive, symmetric).
- **SHACL Data Quality Shapes**: Define data quality rules using W3C SHACL — six categories (completeness, cardinality, uniqueness, consistency, conformance, structural), Turtle round-trip (generate/import), and SQL compilation for triple store execution.
- **Conditional data quality rules**: Guard a conformance or consistency rule with an optional IF block — *IF `status` = active AND `amount` > 1000, THEN `email` must match the pattern*. Conditions use property/operator/value rows, plus `exists` / `does not exist` on relationships, and compile to a SHACL-AF `sh:SPARQLTarget` on export.
- **OWL Axioms**: Express class relationships, property chains, and complex expressions (equivalent, disjoint, union, intersection).
- **OWL Generation**: Automatic generation of W3C-compliant OWL (Turtle by default; JSON-LD on request) from visual design. **Ontology → Generate** also reads [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) **metric views**: dimension columns are entity evidence, measures are never proposed as classes. The Generate source list badges metric views the same way as Context → Metadata → Unity Catalog.
- **LLM-Powered Auto-Map Icons**: Automatically assign emoji icons to entities based on their names using the LLM saved in **Context → Configuration → AI** (Ontology Studio toolbar). Entities that still use the default icon are mapped immediately; if every entity already has a custom icon, the toolbar asks for confirmation before remapping all of them. Unavailable when **No LLM** is selected.
- **Ontology Studio (D3 Graph)**: Force-directed graph view of the full ontology under **Ontology → Studio**. Selecting an entity or relationship shows its URI under the name in the side panel. Click an entity to select it, open its panel, and highlight its 1-hop neighbourhood (connected links + neighbours dimmed). The toolbar **Select** toggle (bounding-box icon) turns click-to-toggle and empty-canvas marquee on without holding a modifier; Ctrl/Cmd-click and Ctrl/Cmd-drag still work when the toggle is off. Ctrl/Cmd-click toggles an entity in a multi-selection without opening the panel. Ctrl/Cmd-drag on empty canvas draws a marquee that replaces the selection with every entity inside the rectangle (an empty marquee leaves the current set). Plain drag on empty canvas still pans; Escape clears a multi-selection (after connection mode, if any). Dragging one selected node moves the whole set. Right-click a multi-selection offers **Create Business View** and **Delete N entities** only — Create Business View writes `Auto_Selection` (numeric suffix on collision) with exactly the selected entities plus object-property/inheritance links whose both endpoints are selected, then opens Business Views. Single-entity right-click still creates `Auto_<entity>` plus the 1-hop neighbourhood. Click a relationship to highlight its two endpoints. Subclasses show dashed inherited outgoing relations from ancestor object-properties (read-only; Mapping reuses the declaring class’s mapping). Toggle inheritance links and the dotted canvas grid (both persisted). Search any entity by name to pan/zoom to it with neighbourhood highlight. Metadata-only saves (label, icon, reference, relationship direction) refresh visible nodes in place; topology changes still rebuild the map.
- **Studio term picker**: *Add Entity*, *Add Relationship* and the canvas *Create Relationship* dialog search the classes and relationships already in the ontology (including imported vocabularies and entities from other contexts) by label, local name, IRI or `prefix:localName`, and reuse the term with its original IRI instead of minting a new one. An existing entity is opened or used as a parent, never duplicated. A class referenced only by IRI is created with that IRI. An unbound relationship is bound in place. A relationship already bound to another pair is refused.
- **Add Entity (Studio)**: *Add Entity* on the Studio canvas (right-click) creates an entity from scratch, with its name checked against this context and the other registry contexts, or imports entities from another registry context, at the version you pick (kept on each imported entity; virtual entities are read from that pinned version, never the latest). A modal lists the source entities with their 1-hop related entities (opt-in), previews the entity, virtual-entity and relationship counts, and offers one mode per entity: **Copy** (default; labelled **Keep existing** when the name already exists here), **Virtual**, or **Rename** (name conflicts only). Copies bring attributes, icon, description, resolvable parent, and the relationships whose endpoints are imported or already exist; source URIs are kept (rename rewrites the local name under the source namespace) and each copy records `importedFrom`. Mappings, rules, constraints and groups are not imported.
- **Virtual entities**: An entity imported as **Virtual** is a read-only reference class that keeps its source URI and is mapped in its source context. Relationships to and from it are created and mapped here, an automatic *Mapped in \<context\>* bridge is derived at read time (a manual bridge to the same target wins), the Explorer retrieves its attributes from \<context\> automatically, and **Unlink** turns it back into a local class. See [Virtual entities](#virtual-entities).
- **Dashboard Mapping**: Assign Databricks dashboards to entity types with parameter mapping for embedded display in the Graph Viewer.

### Data Mapping
- **Mapping Studio**: Map ontology classes and relationships to Databricks tables with an interactive Studio canvas. Subclass entities show inherited outgoing relations as dashed edges and Status-tab links; mapping stays one SQL per property URI on the declaring class.
- **Unity Catalog Metric Views as sources**: UC Metric Views load alongside tables and views in Context → Metadata → Unity Catalog (each source carries an `object_kind` of `table`, `view`, or `metric_view`; metric-view columns are additionally tagged `dimension` or `measure`). The picker and loaded-sources list flag metric views with a dedicated badge. When a metric view is mapped, the `agent_mapping_pge` agent generates metric-aware SQL — dimensions are projected directly, measures are wrapped in `MEASURE(<col>) AS <col>`, and a `GROUP BY` over the projected dimensions is added — never `SELECT *`. A deterministic evaluator rejects any metric-view mapping that selects `*`, leaves a measure unwrapped, or omits the required `GROUP BY`.
- **Direct Edit Mode**: Clicking an already-assigned entity or relationship immediately loads the editable column-mapping grid (no extra Edit button click needed).
- **AI-Powered Wizard**: Generate SQL queries using the domain LLM from **Context → Configuration → AI** with table context from project metadata. Unavailable when **No LLM** is selected.
- **Attribute-Level Mapping**: Map individual ontology attributes to SQL columns with multi-pass matching (exact, normalized, substring, positional).
- **Per-Attribute Include / Exclude**: Each attribute in the **Status tab** of the bottom panel has a checkbox. Unchecking an attribute excludes it from the mapping — excluded attributes are shown with strikethrough styling and a dash icon, are skipped in gap reporting, are not generated in the R2RML export, and are hidden from the auto-mapping agent. Exclusions survive Unmap/re-map cycles and are never overwritten by Auto-Map.
- **Auto-Exclude Unmapped Attributes**: The Status tab exposes an **Auto-Exclude unmapped** button that bulk-excludes all attributes that have no column assignment yet. Useful for quickly scoping a mapping to only the attributes you care about.
- **Exclude Unmapped Entities**: Bulk-excludes every class that has no mapping SQL, plus the object properties whose domain or range is one of those classes — leaving those edges active would keep failing Build. Available as **Exclude unmapped** on the Mapping Studio toolbar next to **Auto-Exclude**, and on the **❌ Not Mapped** node of the Manual mapping tree. Both state the count and ask for confirmation before applying, and both are reversed by **Include excluded**. Unlike **Auto-Exclude**, which only drops orphans and inheritance-only nodes, this also covers connected classes that Auto-Map never mapped — the common case after importing a large ontology such as BFO or CCO. Build behaviour is unchanged: excluding is the explicit way to scope a build, and an unmapped term left included still blocks it.
- **Labels in the Manual mapping tree**: Entities and relationships show their `rdfs:label` first, then the local name in muted text. For example, a BFO or CCO class reads *Act of Communication* `ont00000003` instead of the bare code. Domain and range use the class labels too, rows are sorted by the text shown first, and the tooltip gives the full IRI.
- **Partial Mapping Detection (includes-aware)**: Entities with incomplete attribute mappings are highlighted orange on the Studio canvas. The check now considers only *included* attributes — an entity is green when every included attribute has a column assignment, regardless of how many attributes are excluded.
- **Auto-Map**: Batch-map all unmapped entities and relationships asynchronously with progress tracking.
- **Auto-Map KPI — Excluded Counts**: Entity, Relationship, and Attribute KPI tiles on the Auto-Map page show the number of excluded items alongside mapped/total counts (e.g. `13 / 13 · 1 excl.`).
- **Metadata Quality Warning**: The Auto-Map page detects tables and columns with missing `COMMENT` descriptions and displays a collapsible warning. Poor metadata quality reduces LLM mapping accuracy; a direct link opens the Context → Metadata → Unity Catalog editor.
- **Re-Assign Missing Attributes**: Targeted re-mapping for entities that have some included attributes unmapped (excluded attributes are ignored by this check).
- **Column Names with Spaces / Special Characters**: The auto-mapping agent is instructed to backtick-quote unsafe column names and alias them to safe `snake_case` names. The R2RML generator double-quotes column names (per R2RML spec §7.4) in `rr:column` values and `rr:template` column references whenever a name is not a plain SQL identifier.
- **Unity Catalog table names**: Mapping SQL must use `catalog.schema.table` or separately quoted segments (`` `catalog`.`schema`.`table` ``). A single pair of backticks around the full three-level name is rewritten on save/submit and flagged by Context → Setup → Initialize → Diagnostics (`uc_fqn_quoting`).
- **Preview Limit**: Control the number of preview rows displayed in the Mapping grid; SQL is stored without LIMIT clause.
- **Unified Panel UI**: Studio Mapping and Status share the same bottom mapping pane (tabs, forms, tables).
- **SQL Query Testing**: Test and validate SQL queries directly in the mapping interface before saving.
- **Relationship Direction**: Control forward, reverse, or bidirectional relationships with visual indicators.
- **R2RML Generation**: Automatic generation of W3C-compliant R2RML mappings from visual configuration. Excluded attributes are never emitted as `rr:predicateObjectMap` triples.
- **Unmap all**: Clear every entity and relationship mapping from **Context → Setup → Initialize → Mapping / Status** via a shared confirmation dialog (`Unmap all`). Hidden (excluded) entities and relationships and excluded attributes are **kept**: only the mappings are deleted, so hidden items stay grey instead of turning red ("not mapped"). The same holds when you unmap a single entity or relationship — an excluded item stays excluded.
- **Allowed values in Diagnostics**: an *Allowed values* warning lists up to 20 source values that the attribute does not allow. Correct them in the mapping SQL, or add them to the attribute.
- **Mapping Diagnostics**: **Context → Setup → Initialize → Diagnostics** lists only warnings and errors. Queries that return rows are informational (row count badge), not failures. Excluded attributes and relationship ID columns are not reported as missing, including Spark implicit aliases (`obj_id s` → `s`).

### Intelligence
- **Home**: Opening Intelligence lands on a tile directory (Configuration, Discovery, Simulation) with links to the Starter Guide and this operator guide.
- **Cohort design and run**: **Intelligence → Configuration → Cohorts** is one page with two tabs. **Design** authors grouping rules; **Runs** previews and materialises them (`:inCohort` and/or a Unity Catalog table). Former Ontology / Knowledge Graph Cohort pages and the old **Runs** entry redirect here.
- **Analytics**: **Intelligence → Discovery → Analytics** runs the centrality job (see **Graph Analytics** below). Tabs: **Dashboard** (KPIs, metric histograms, ranking chart), **Data Model Health** (flat entity types to exclude from the sync), **AI Insights** (**Interpret** with the domain LLM; **Add to audit trail**), and **Runs** (every launched analysis, failed ones included).
- **Community detection**: **Intelligence → Discovery → Communities** previews a label-propagation partition computed on a Databricks job (optional entity-type scope, modularity, convergence), then **Materialize** writes `Cluster` + `:inCluster` triples (one active partition). Explorer colours and collapses that partition; **Purge** removes it.
- **Pattern detection**: **Intelligence → Discovery → Patterns** lists saved neighbourhood snapshots; **New** opens the Detect dialog (entity, hops, numeric bins, min support, refine top-N, each with an (i) tooltip), runs a Databricks job, saves the run automatically to Unity Catalog, and opens it. Run KPIs: Hops, Entities, Patterns, Coverage; a bar chart ranks matching entities; each pattern shows the detail level, a layered diagram with hover lineage highlight and relationship badges, and a **Matching entities** dialog. The graph is never changed.
- **What-if sandboxes (Scenarios)**: Assert hypothetical facts (Set / Add / Remove) on a private copy of an entity neighbourhood or a cohort, re-run the ticked reasoning phases, and inspect the before/after diff. The Original Graph is never mutated. Knowledge Graph **Explorer**, **Query**, and **Chat** share a **Graph** dropdown listing live inferred, live asserted, and one entry per ready sandbox (and Results → **Explorer** opens the sandbox). GraphQL and Chat tools read that overlay; SPARQL still compiles to mapped warehouse tables.
- **Compare and Evaluate**: **Intelligence → Simulation → Compare** overlays a ready sandbox on today's Original Graph (inferred or asserted only) with colour-coded nodes and links and exact metrics; **Evaluate** asks one question to both graphs, adds a business-insights commentary, and builds a printable / PDF report.
- **How it works tabs**: Communities, Patterns and Scenarios each have a **How it works** tab with business-friendly diagrams, an energy & utilities example, and collapsed technical details. Every Intelligence page header has the **ontology discussion** button and the graph readiness badge.
- **Scenario workbench**: **General**, **Hypothetical facts** (Set / Add / Remove; **Add fact** wizard; **Propose facts** drafts facts from plain language for review), **Reasoning** (T-Box, Simple rules, Graph reasoning, Complex rules) and **Results** (Added / Removed tables). Header buttons **Save**, **Run**, **Purge**. **Simulate from here** on an Explorer entity pre-fills the scope.
- **Compare metrics and report**: the overlay loads for a ready scenario; **Metrics** shows exact counts; **Selection & Guide** explains the clicked node or link; **Evaluate** → **Ask both**, **Business insights**, **Open report** and **Export PDF**.
- **Cohort runs**: the **Runs** tab previews a rule and materialises it to `:inCohort` and/or a Unity Catalog table (**Outputs**); **Purge overrides** (Build page ⋮ menu) removes the materialised cohort and reasoning triples.
- **Background runs and history**: long operations appear in the navbar **Activity** panel; Analytics **Runs** and Settings → Automation → Runs (admin) keep the history.

### Graph (Sync & Explore)
- **Two Layers**: Every build materializes a Delta view (Unity Catalog, governance) and a Graph DB engine ([Lakebase Postgres](https://docs.databricks.com/aws/en/oltp/) today; pluggable behind `GraphDBFactory`).
- **Readiness Status**: Validates ontology, entity mappings, relationship mappings, and attribute mapping completeness before enabling sync and explore actions.
- **Graph readiness indicator**: Each Knowledge Graph sub-page (Explorer, Chat, Overview, GraphQL, Data Quality, Inference) and **Intelligence** pages (including Cohorts, Analytics, Communities, Patterns, Scenarios, Compare) show a badge next to the title — *Building…*, *Graph ready · \<backend\>*, or *Graph not initialized* with a **Go to Initialize** shortcut. The backend label reflects the domain's selected engine (Lakebase / Lakehouse / Neo4j).
- **Triple Store Sync**: Synchronize generated triples to a Unity Catalog table — SQL is generated automatically from R2RML mappings (no manual query writing required).
- **Last Updated Timestamp**: Triple store status displays the last modification date and time retrieved from Unity Catalog Delta table metadata (`DESCRIBE DETAIL`).
- **Auto-Load Triple Store**: Triples and Graph Viewer views automatically load data from the triple store on navigation (no manual button click required).
- **Async Quality Checks**: Validate data against ontology constraints (cardinality, value, property characteristics, global rules) asynchronously with progress tracking.
- **SHACL Validation**: Run SHACL shapes against the triple store — shapes are compiled to SQL and executed against the triple-store VIEW, with violation reporting and pass rates.
- **Triples Grid**: Interactive data grid with sorting, filtering, and grouping capabilities to browse triple store contents.
- **Graph Viewer**: Interactive sigma.js WebGL-powered graph to explore entities and relationships visually with search, filtering, depth control, and entity detail panels. **Find Path** highlights the shortest undirected path(s) between two loaded entities (text search picker) without querying the rest of the store. The bottom-left stopwatch reports the latest search's Preview, Expansion, Display, and Total times (seed-selection dwell excluded). Delta/Lakehouse expansion traverses and fetches the bounded subgraph in one Query Warehouse statement; other graph backends retain native or iterative traversal. Graph status on first paint is cache-first so Explorer is not blocked on full triple `COUNT(*)` scans.
- **Search cache switch**: Context Backend (Lakehouse / Lakebase) enables or disables adjacency, entity-search, and property companions. The cache is built when the version is served (publish or **Refresh serve**) and only read once the version is PUBLISHED. Public find, session find/filter, GraphQL, and MCP `describe_entity` accept `cache` to force companions on or off for one request.
- **Lakehouse//RT query path**: Administrators can enable **Use Lakehouse//RT for queries** under **Settings → Lakehouse → [SQL Warehouse](https://docs.databricks.com/aws/en/compute/sql-warehouse/)**. Builds stay on a classic or serverless **Build** warehouse; Query is a distinct optional warehouse because RT compute rejects `CREATE VIEW` / CTAS. The native Kernel backend, bounded retries, and an optional **Use CloudFetch** toggle (**Settings → Databricks**) keep RT reads working in [Databricks Apps](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/).
- **Data Cluster visualization**: Explorer View tab colours and collapses communities materialized from **Intelligence → Discovery → Communities** (label propagation on a Databricks job). Detection and materialize live on Intelligence, not Explorer.
- **Graph Analytics**: **Intelligence → Discovery → Analytics** computes five centrality metrics over the mapped knowledge graph using a serverless Databricks Lakeflow job: PageRank (global influence), Betweenness Centrality (bridging, Brandes–Pich estimate), Degree Centrality (raw connectivity), Closeness Centrality (reachability, Brandes–Pich estimate), and Clustering Coefficient (local density). Results are organised in three tabs — **Dashboard**, **Data Model Health**, and **AI Insights**. The Dashboard shows a KPI row, then a **distribution strip** of five small histogram tiles (one per metric) summarising **every scored node in the graph** — so you can tell whether a top-ranked score is an outlier or typical — followed by a single full-width ranked **point-and-line chart** for the selected metric across **all scored nodes** (sorted by rank). Each metric switch uses one `/dtwin/metrics/series` response. The warehouse ranks every node and returns only the first and last node of each of **1,000 rank buckets** (at most **2,000 points**, whatever the graph size); the chart reports exhaustive total vs rendered points in the status line. Click a distribution tile or use the segmented control to switch metrics; a **Log scale** toggle redraws the histograms on a logarithmic count axis for heavy-tailed metrics. Histograms use 20 linear bins; median and p90 are interpolated approximations and labelled as such. Betweenness and Closeness are Brandes–Pich estimates and may be unavailable for a run (depth cap / pivots disabled) — their tiles then read "Not computed for this run". Legacy cached results (computed before this redesign) still render KPIs, the ranking chart and the detail table; distribution tiles prompt you to re-run the analysis. Clicking a ranking point navigates directly to the entity in the Graph Viewer. A PageRank Detail Table shows all five scores side-by-side with relative mini-bars, and **Top N now controls this table only** (not the chart). The ranking chart card has an explanatory popup (formula, worked example, importance). **Run Analysis** opens an **Analysis scope** dialog where an optional entity type restricts the run to a single class; the scope resets to the full graph each time it opens, and the funnel line above the results always names the scope the displayed result was computed with. Requires the admin toggle enabled, the job bundle deployed, and the domain built (which materialises the Delta snapshot the job reads).
- **AI Graph Interpretation**: After running an Analytics computation, click **Interpret** to invoke the `agent_graph_interpreter` AI agent. The agent uses the LLM saved in **Context → Configuration → AI**, may call `get_entity_details` to look up top-ranked entities, and produces three structured insight sections (Key Findings, Notable Entities, Recommendations). Results are rendered as styled Bootstrap cards with markdown support. Clickable entity names in "Notable Entities" jump to the Graph Viewer. Unavailable when **No LLM** is selected.
- **Audit Trail Integration**: From the AI Insights card, click **Add to audit trail** to post the AI-generated interpretation as a comment on the current domain version (markdown-formatted). The discussion panel opens automatically to show the new entry.
- **Dashboard Embedding**: View assigned Databricks dashboards with entity-specific parameters directly in the Graph Viewer.
- **Class Actions (Unity Catalog functions)**: Bind any number of UC functions to an ontology class in **Ontology → Studio → Behaviour → Functions**, each with its own description. Run them on a node from the details pane or its right-click menu; the result (scalar or table) opens in a popup. Each function must take exactly one argument — the entity's ID — and the invocation endpoint enforces an allow-list so only functions declared on the node's own class can be called. The same actions are surfaced to the MCP server through `get_entity_context` and `invoke_entity_action`.
- **Class Actions (Databricks Jobs)**: In the same **Behaviour** tab (**Jobs** section), bind workspace Jobs that declare an `entity_id` parameter. OntoBricks only starts the Job (`run_now`); Spark still uses the Job's run-as identity. On Lakehouse domains in App mode the trigger is on-behalf-of the signed-in user. Triggering a Job from Explorer opens a popup that checks the run actually started and tells you right away whether it is **Running** or **Queued**, with a link to the run in Databricks. The popup keeps following the run while it is open (Running → Succeeded / Failed), and you can close it at any time: the run stays in the navbar **Activity** panel (`bi-inboxes`), which shows its live state and the same run link. Invoke the same `job:<job_id>` name from Explorer or MCP `invoke_entity_action`.

- **Entity Inference Rules (IF-THEN)**: In **Ontology → Studio → Behaviour → Inference rules (IF-THEN)**, attach one or more IF-THEN rules to a class. The picker lists only the rules whose atoms cite the class or one of its parent classes. In **Graph → Explorer**, run a rule on a node from the details pane or its right-click menu. A confirmation modal shows the rule, then the rule runs **scoped to that entity**, the inferred triples are materialised into the graph, and the canvas refreshes. With a **simulation** selected as the graph source, the same action reads and writes that sandbox instead of the Original Graph. MCP clients get the same capability through `run_entity_business_rule`, which runs immediately without a confirmation step against the Original Graph. Running a rule requires the **Builder** role on the domain. Renaming or deleting a rule in the IF-THEN editor updates the class references. Neo4j supports graph-shaped rules with class and object-property atoms; unsupported literal or builtin atoms report an explicit rule error.
- **Virtual Attributes (computed on demand)**: A class of attribute that no mapping feeds and no build materialises — a Unity Catalog function computes it from the entity's ID when someone asks. Declare them in **Ontology → Studio → Attrs. → Virtual attributes** by picking a UC function that takes exactly one parameter; one attribute is created per returned column (or a single one for a scalar function), read from `information_schema`. In the Graph Explorer they appear in their own **Virtual Attributes** section under the mapped ones with a per-function **Compute** button, a **Compute all**, and a right-click shortcut; computed values are cached per entity for the page's lifetime, with **Recompute** as the refresh. Over MCP the declarations always ride along with `get_entity_context`; when a question is about a virtual attribute's value, the model should call `compute_virtual_attributes(entity_uri)` to run the UC function — nothing is computed unless asked. A failing function reports its error without denying the attributes that still resolve. Because they are never materialised, virtual attributes are **not queryable** in SPARQL or GraphQL and take no part in mappings, R2RML, SHACL or data-quality checks.
- **Entity SHACL facets**: Check one entity against every enabled SHACL shape that applies to it — the shapes on its class, on its parent classes, and the global ones. In **Graph → Explorer**, right-click a node and choose **Data quality → Data Quality Checks (N)**, or use **Check** in the node's **Data quality** section. The check runs in the background: a notification confirms it started, the node's **Details** pane opens with its **Data quality** section expanded, and a scrollable activity log shows the progress while the
check runs, then one gauge per dimension (completeness, cardinality, uniqueness, consistency, conformance, structural): the share of checked shapes that passed, ignoring the ones that did not apply, were not evaluated or errored — a dash means nothing in that dimension could be checked. Clicking a gauge opens its section. Below, the shapes are listed by dimension in sections that start collapsed, each with its status — passed, failed (with its severity), not applicable (guard condition false), not evaluated (no SQL translation, such as `sh:closed`) or error — the values the entity carries on the constrained property, and the ancestor an inherited shape comes from. The status chips filter the list and open the sections that hold a match. Results are cached per entity for the page's lifetime; **Re-check** recomputes them. Checked nodes get a ring on the canvas: red when a Violation failed, amber when a Warning/Info failed or a shape errored, green when every shape passed or did not apply. **View → Quality rings** hides the rings. MCP clients get the same check through `check_entity_shacl_facets(entity_uri)`, which can be disabled per domain in the MCP policy.
- **Graph Chat Depth is a hard limit**: The **Depth** dropdown now caps how far the assistant can traverse (`describe_entity` never goes deeper than the selected value, whatever the model asks for), so the same question no longer returns different totals at different settings. Search results list the entity types reached with counts, and a truncated result is reported as an explicit `TRUNCATED` warning with the number of omitted triples. The assistant is told not to present a total as complete when a type is missing or the result is truncated. Not yet covered: *Auto* depth and an aggregate counting tool (issue #252).
- **Graph Chat ↔ MCP alignment**: Graph → Chat discovers Datasets, Bridges, and Class Actions the same way MCP does (`get_entity_context`). Executing an Action from Graph Chat is **confirmation-gated**: the agent proposes via `request_entity_action`, the UI shows a Confirm/Cancel card, and only Confirm runs the allow-listed UC function. Graph Chat does **not** expose MCP's direct `invoke_entity_action` tool.
- **Named Neo4j connections**: Settings → Neo4j holds multiple named Bolt profiles (URI, database, username, [Databricks secret](https://docs.databricks.com/aws/en/security/secrets/)). Domains with Graph Backend = Neo4j must pick one connection on Context Backend; Test connection / Objects operate on the selected profile.
- **Violation Details**: View quality check violations in a detailed modal with entity information.

### Project Management
- **Lakebase registry**: Save and load domains from the Postgres registry (optional GitHub mirror; [Unity Catalog Volume](https://docs.databricks.com/aws/en/volumes/) is for ad-hoc export bundles only).
- **Version Control**: Context → Versions presents newest-first cards with Loaded and Latest badges, metadata, and inline lifecycle actions that immediately synchronize global badges and read-only state. App administrators can permanently delete only older, unloaded Draft versions; loaded, latest, In Review, and Published versions are protected, and the destructive Lakebase statement atomically rechecks Draft status before Knowledge Store cleanup. Registry-row deletion and Knowledge Store cleanup cannot share one transaction; a cleanup failure therefore returns a truthful 5xx partial-deletion error rather than success. Lifecycle status (Draft / In Review / Published) is separate from the **Active** version exposed through API/MCP, which is selected in **Registry → Browse**.
- **Single-editor concurrency**: A DRAFT domain version can only be **edited by one user at a time**. The first opener edits; anyone else opening the same version is automatically **read-only** with a banner naming the current editor. The lock uses a **renew-only lease** — the editor's browser keeps it alive while the domain is open, so an active session never expires, but a lock left behind (crashed/abandoned tab) auto-releases once its lease lapses (configurable in **Settings → Global → Edit Lock Lease**, or via `ONTOBRICKS_EDIT_LOCK_TTL_S`; default 10 min; `0` disables). It is also released immediately when the editor clicks **Close** (which prompts *Save before closing?* and returns to Home) or an **app-admin takes over**. The **Save** and **Close** buttons sit together in the domain sub-navigation.
- **Context General (Cockpit)**: Readiness tiles including **Active Version** — the version currently exposed via API/MCP (from the registry), with a *(not loaded)* hint when it differs from the version open in the session. Distinct from “latest on disk” vs read-only UI gating (still driven by whether the loaded version is the latest).
- **Audit Trail**: Context → Governance → Audit trail splits ontology vs mapping into tabs (plus Status, Builds, and GitHub). Change rows are compact: the icon is the action, and the line names the asset with previous → new values on edits. Events are buffered in the working session and flushed to the registry (`domain_change_events`) on **Save to registry**. A version dropdown scopes the timeline. GitHub pushes that produced a commit or warning appear on the GitHub tab.
- **New-domain loading**: After **New Context** from the navbar, a full-page spinner runs until Context → Configuration has finished its initial fetches (LLM endpoints, version status, domain info).
- **Load lands on Context → Home**: Home → Open, navbar **Load Context**, Registry → Browse → Load, Context → Versions load/reload, and domain import navigate to `/domain/?section=home` instead of reloading the current page. Configuration (`?section=information`) hydrates on demand. Publication / Validation jumps keep `?section=review`. New Context still opens Configuration after the first save.
- **CamelCase context names**: New contexts must use alphanumeric CamelCase names (no spaces or special characters); the creation UI sanitizes as you type and the backend rejects invalid names.
- **Context → Configuration — Knowledge Graph fields**: Triple-store FQN and Graph DB table name (e.g. Lakebase `g_<domain>_v<version>`) refresh when the domain name is **committed** (blur / `change`) or the version changes, so previews match naming rules before save. When the backend is Neo4j, a required **Neo4j connection** dropdown lists Settings profiles (no per-domain database override).
- **Duplicate context names**: Save to registry is blocked when the sanitized name already exists (`/domain/check-name` + guard on **Save**); inline validation clears when the name is cleared or the check errors.
- **Navbar context identity**: Top bar name/version invalidate cached `/navbar/state` (and related caches) after domain mutations so reloads and navigations do not show stale labels for up to 15 seconds.
- **Import/Export**: Import OWL (Turtle, RDF/XML, JSON-LD) and RDFS ontologies, import industry-standard ontologies (FIBO, CDISC, IOF, HL7 FHIR R4/R4B/R5), import/export R2RML mappings, and export OWL as Turtle or JSON-LD.
- **Align IRIs on Base URI**: Ontology Studio → General previews, then moves the entity, relationship and code list IRIs minted under another namespace (e.g. after a clone) under the context Base URI (a code list moves with its values; imported lists with an external IRI are kept) and points each virtual entity back at the IRI of its source class, updating mappings and rules. `POST /ontology/align-iris` (`{"dry_run": true}` to preview).
- **Clone a Context**: Admins can clone a chosen version of a context into a new context (v1, DRAFT) from **Registry → Browse**, with a new name and Base URI (URIs rewritten); ontology, mapping, settings and documents are copied, the graph is not.
- **Registry OBX Export/Import**: Export one or more registry domains to a portable `.obx` file directly from **Registry → Browse** with per-domain version-mode selection (Latest / Active / All / Choose). Import with per-domain selection checkboxes plus conflict resolution (Skip / Add missing versions / Rename). Existing local versions are never replaced; the highest newly written version starts as DRAFT. An integer `format_version` field ensures backward compatibility as the format evolves.
- **GitHub Repository Mirror**: One GitHub repository per instance (**Settings → GitHub**) receives a commit on every registry save, organised by domain and version, with the OWL and R2RML Turtle files next to the JSON sources (ontology, rules, mappings, layouts, options). Restore with **Import → Load from GitHub repository**. See [Configuration → GitHub](#configuration--github-repository-mirror).
- **Project Save/Load**: Save and load projects as JSON for backup or sharing.

### Databricks Integration
- **Native Unity Catalog Support**: Browse catalogs, schemas, tables, and volumes directly from the UI. Table, schema, and catalog names may start with a digit (for example `5_g_subscribers`) when they are backtick-quoted, matching Unity Catalog.
- **SQL Warehouse Connectivity**: Connect to Databricks SQL Warehouses for query execution, with a dedicated Build warehouse and an optional Lakehouse Query warehouse (see Graph → Lakehouse//RT query path).
- **Dashboard Integration**: Fetch and embed Databricks dashboards with dynamic parameter mapping.
- **LLM picker**: Context → Configuration → AI (and New Context) browse Unity AI Gateway model services first, then legacy Model Serving endpoints. **No LLM** is a strict domain-level opt-out for every in-app LLM action.
- **Secure Credentials**: Databricks credentials are never saved to project files.

### GraphQL API
- **Auto-Generated Schema**: Strawberry GraphQL schema is derived from the ontology at runtime — each class becomes a type, each data property a field, each object property a typed relationship.
- **Nested Entity Traversal**: Query entities with nested relationships (e.g., `customers { hasInteraction { label date } }`) instead of flat triple lists. Query param `cache` (true/false) overrides the domain Search cache switch.
- **GraphiQL Playground**: Interactive in-browser IDE available per project at `/graphql/{project_name}`, with auto-complete, documentation explorer, and query history.
- **Schema Introspection (SDL)**: Machine-readable SDL endpoint (`/graphql/{project_name}/schema`) for external tool integration.
- **Batch Resolution**: Resolvers batch-load triples from the triple store to prevent N+1 query issues.
- **Per-Project Schemas**: Each project gets its own schema, cached and automatically invalidated on ontology changes.

### MCP Server (AI Integration)
- **Model Context Protocol**: Expose the graph viewer to LLM agents via MCP (Streamable HTTP + stdio transports).
- **Project Selection**: Two-step workflow — `list_domains` to browse available graph viewers, `select_domain` to activate one.
- **Entity Discovery**: `list_entity_types` and `describe_entity` provide human-readable text descriptions with BFS traversal. `describe_entity` accepts optional `cache` (true = require companions, false = live SPO).
- **GraphQL via MCP**: `get_graphql_schema` and `query_graphql` tools let LLM agents introspect and query the typed GraphQL API.
- **Per-Domain MCP Policy**: Each domain picks, in **Context → Configuration → MCP**, which of the eight domain-scoped tools it publishes and how its ontology attachments (Datasets, Bridges, Actions, Virtual attributes) are surfaced — **Preferred** (the hint becomes a directive instruction), **Normal**, or **Disabled** (withheld from every MCP *and* external REST response). The four registry-level tools stay always-on, since they run before a domain is resolved. An unconfigured domain behaves exactly as before.
- **Hot Tool-Set Switch**: The tool list is recomputed inside `select_domain` using FastMCP session-scoped visibility, so policy changes land without an MCP restart. Tools also re-check the policy on entry, so a stale cached tool list gets a refusal rather than a result. The selected domain is isolated per MCP session id; clients that do not reuse a session (Playground) must pass `domain_name` or set `MCP_DEFAULT_DOMAIN`.
- **Databricks Playground**: Deployed as `mcp-ontobricks`, auto-discoverable by LLM agents in the Databricks Playground.
- **Multi-Client**: Works with Cursor, Claude Desktop, or any MCP-compatible client.

### Navigation & UX
- **Configurable UI branding**: Admins set application title, primary color, brand icon, and default entity icon under **Settings → Configuration → UI**. Title/color/logo are previewed locally then saved atomically to the registry `global_config.ui_branding` object; the default entity icon is written immediately to `default_emoji`. **Default** restores factory title/color/logo as a preview (Save to persist) and restores 📦 immediately. All users see the saved brand; only admins can change it.
- **Deep-Linkable Sections**: Sidebar section changes push `?section=<id>` to browser history — sections are bookmarkable and navigable with Back/Forward.
- **Registry modal from navbar**: Open **Registry → Browse** as a modal overlay from the top navbar without leaving the current domain; legacy `/registry/` URLs redirect into Home with the modal opened.
- **Registry Browse for “Active” version**: Expand a domain in **Registry → Browse** to set which version is **Active** (API/MCP); the Domain app no longer exposes a per-version toggle on **Context → Versions** (badge only).
- **Versions popup New Version**: The navbar Versions popup can create the next DRAFT version of the open domain; Context → Versions uses the same action. The loaded-domain badge stays visible across Settings navigation and transient navbar refresh failures.
- **Navigation context**: The L2 row shows the domain and version badge, Open / Close / Save, and the app switcher; the sidebar starts on **Home** for each workspace. **Open** shows the Contexts popup on the current page (no redirect, no save prompt); **Close** keeps its save/discard prompt.
- **Keyboard Shortcuts**: `Cmd/Ctrl+S` to save domain, `Cmd/Ctrl+K` to focus sidebar search, `?` for a shortcut overlay.
- **Toast Notifications**: All user feedback uses non-blocking toast notifications (no `alert()` dialogs).

### Performance
- **SQL Connection Pooling**: `SQLWarehouse` maintains `queue.Queue`-based pools of database connections, eliminating per-query TLS handshake overhead. Pools are **keyed by caller identity** ([service principal](https://docs.databricks.com/aws/en/admin/users-groups/service-principals) vs a hash of each user's OBO token) so a connection minted for one user is never reused for another.
- **Dedicated Thread Pool**: Blocking Databricks I/O runs in a dedicated `ThreadPoolExecutor` (configurable via `ONTOBRICKS_THREAD_POOL_SIZE`, default 20). Knowledge Graph stats, load, BFS, and neighbour expansion run on that pool so a slow warehouse query does not freeze the rest of the UI. Explorer preview applies seed `LIMIT` in SQL.
- **Consistent Asset Versioning**: All static assets use deterministic `?v={{ asset_version }}` cache busting.

### Security
- **CSRF Protection**: Double-submit cookie pattern for all state-changing requests; `X-CSRF-Token` header auto-attached by the frontend fetch wrapper.
- **Secure Cookies**: Session cookies use `secure=True` and `samesite=lax` in Databricks Apps deployments (HTTPS-only).
- **On-Behalf-Of (OBO) Unity Catalog access**: In Databricks Apps, every non-build UC data read runs as the **signed-in user**, not the app service principal — SPARQL/GraphQL Delta reads, Graph Explorer, mapping preview & UC browse, Class Actions (`EXECUTE`), and virtual-attribute compute all use the caller's forwarded token (`x-forwarded-access-token`). UC governance is therefore enforced per user. The path is **fail-closed**: a UC read with no forwarded user token is denied rather than silently run as the SP. Build (view/triplestore materialisation) stays on the control-plane service principal. Local dev is unaffected (OBO is a no-op outside App mode).
- **Ontology → Evolve temporary arm graphs**: Probes and access checks run on-behalf-of the caller, `/evolution/runs*` requires at least the domain Builder role, and arm builds/queries run as the app service principal in `<registry_catalog>.<registry_schema>`. See [Deployment Guide §3.2.1](deployment.md#321--registry-schema-grant-review-when-ontology-evolve-is-enabled) for grant review and `*__evo*` auditing.
- **Per-domain graph gating (Lakebase / Neo4j)**: Reads against backends that carry no UC identity (Lakebase Postgres, Neo4j) require **Team membership** on the loaded domain — at least the **Viewer** role — enforced by `assert_domain_graph_read` on every graph read endpoint; App admins bypass. The MCP server forwards the end-user identity on acting headers (not `x-forwarded-*`, which the UI Apps proxy overwrites from the MCP service principal) so the same OBO + Team rules apply to MCP-driven reads.

### Observability
- **Structured JSON Logging**: Set `LOG_FORMAT=json` for machine-readable log lines with `ts`, `level`, `logger`, `module`, `func`, `line`, `msg` fields.
- **Request Timing**: Middleware logs method, path, status code, and duration (ms) for every non-static request.

### Deployment
- **Databricks Apps Ready**: Deploy as a native Databricks App with service principal authentication.
- **MCP Server App**: Separate `mcp-ontobricks` Databricks App for Playground integration.
- **Local Development**: Run locally with hot-reload for development and testing.
