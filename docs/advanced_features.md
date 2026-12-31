# Advanced features

Deeper topics beyond the day-to-day flow in the [User Guide](user-guide.md)
and the [Intelligence](intelligence.md) operator guide: how OntoBricks models
an ontology, how domains move between environments (OBX and GitHub mirror),
and constraint-based cohort discovery.

<!-- toc -->
**Contents**

- [Ontology specifics](#ontology-specifics)
  - [1. Dual identity: name (ID) vs label](#1-dual-identity-name-id-vs-label)
  - [2. URI minting (TBox)](#2-uri-minting-tbox)
  - [3. Studio node / resource types (TBox)](#3-studio-node--resource-types-tbox)
  - [4. Custom vocabulary http://ontobricks.com/schema#](#4-custom-vocabulary-httpontobrickscomschema)
  - [5. Attributes vs relationships (asymmetric model)](#5-attributes-vs-relationships-asymmetric-model)
  - [6. Instance identity (ABox / knowledge graph) — ID vs label again](#6-instance-identity-abox--knowledge-graph--id-vs-label-again)
  - [7. Graph node types (runtime, not OWL)](#7-graph-node-types-runtime-not-owl)
  - [8. What the parser and generator consume](#8-what-the-parser-and-generator-consume)
  - [9. Other product rules that shape the ontology](#9-other-product-rules-that-shape-the-ontology)
  - [10. Code map](#10-code-map)
- [Registry import and export](#registry-import-and-export)
  - [OBX Export / Import (Browser UI)](#obx-export--import-browser-ui)
  - [Load from GitHub repository](#load-from-github-repository)
  - [Listing domains (Registry → Browse)](#listing-domains-registry--browse)
  - [Large registries](#large-registries)
  - [Comparison of export/import methods](#comparison-of-exportimport-methods)
- [Cohort discovery](#cohort-discovery)
  - [1. Mental model](#1-mental-model)
  - [2. Authoring a rule (UX)](#2-authoring-a-rule-ux)
  - [3. Output destinations](#3-output-destinations)
  - [4. Persistence (where rules live)](#4-persistence-where-rules-live)
  - [5. The algorithm](#5-the-algorithm)
  - [6. Idempotency guarantees](#6-idempotency-guarantees)
  - [7. Worked examples](#7-worked-examples)
  - [8. API summary](#8-api-summary)
  - [9. Stage 2 — natural-language rule generation](#9-stage-2--natural-language-rule-generation)
<!-- /toc -->

---

## Ontology specifics


OntoBricks is **not a general RDF editor**. Studio keeps a **class/property OWL
model** plus a **Databricks-facing annotation layer**. Anything else is either
compiled into that model or parked as leftover triples (`rdf_extras`).

This page is the catalog of those product-specific conventions: identifiers,
labels, node types, the `ontobricks:` vocabulary, instance URIs, and what
import/export actually consume.

Related: [User Guide — Studio](user-guide.md), [Import / Export](#registry-import-and-export),
[Architecture — OWL generation](architecture.md#owl-generation).

---

### 1. Dual identity: `name` (ID) vs `label`

Every class, property, and group has two identities:

| Field | Role | RDF |
|---|---|---|
| `name` / `localName` | Stable identifier, URI fragment, GraphQL/SQL key | last segment of the resource IRI |
| `label` | Human-readable display name | `rdfs:label` |
| `alternate_labels` | Synonyms | `skos:altLabel` |

- Studio and the generate wizard mint `name` from the label: **PascalCase**
  for classes, **lowerCamelCase** for properties and relationships.
- If there is no label, the UI falls back to `name`.
- Import can keep a file’s `rdfs:label` (and optional `label_lang`) separate
  from the domain/project name.
- Renaming `name` remints the IRI (`base_uri + name`) when the stored URI’s
  local name no longer matches.

Recommended naming (enforced more by convention and sanitization than by OWL):

- Entities: `Person`, `CustomerOrder`
- Relationships: `worksIn`, `hasOrder`
- Attributes: `firstName`, `orderDate`
- No spaces in IDs (spaces become `_` on export)

Allowed identifier characters: letters, numbers, underscores, hyphens. Names
are case-sensitive (`Person` and `person` are different).

---

### 2. URI minting (TBox)

- Default namespace: `https://databricks-ontology.com/{DomainName}#`
  (Settings → Default Base URI Domain; Custom toggle allowed).
- Ontology resource IRI is the **base without `#`**:
  `https://databricks-ontology.com/MyOrg`.
- Class/property IRI is **`{base_uri}{name}`**, unless a stored `uri` still
  matches that local name.
- Import also stores full IRIs so external parents survive export:

  | JSON field | Meaning |
  |---|---|
  | `cls["uri"]` / `prop["uri"]` | Resource IRI; generator prefers this over `base_uri + name` |
  | `cls["parent_uri"]` | Full `rdfs:subClassOf` IRI when the parent is named (not a restriction) |
  | `prop["domain_uri"]` / `prop["range_uri"]` | Full domain/range IRIs |

- Turtle export binds a lowercase sanitized ontology-name prefix plus
  `ontobricks:`.

Implementation: `ClassModel.ensure_uris`,
`OntologyGenerator._effective_uri`.

---

### 3. Studio node / resource types (TBox)

These are the first-class things Studio edits. Everything else is either a
blank-node restriction or leftover RDF.

| Kind | OWL / custom | Notes |
|---|---|---|
| **Class / entity** | `owl:Class` | Skip `owl:Thing`; skip blank nodes |
| **Attribute** | `owl:DatatypeProperty` | Owned by a class (`classes[].dataProperties` is source of truth) |
| **Relationship** | `owl:ObjectProperty` | Domain/range are classes; no nested attributes on the edge |
| **Group** | `owl:Class` + `ontobricks:isGroup true` | `owl:equivalentClass` / `owl:unionOf` members; **not** shown as a normal entity |
| **Inheritance** | `rdfs:subClassOf` | Named parent only; restriction blank nodes go to constraints |
| **Axiom / expression** | `equivalentClass`, `disjointWith`, `disjointUnionOf`, `unionOf`, `intersectionOf`, `complementOf`, `oneOf`, `inverseOf`, property chain, `disjointProperties` | Separate Expr. & Axioms store |
| **Cardinality / value restriction** | `owl:Restriction` on `subClassOf` | `min`/`max`/`exactCardinality`, `allValuesFrom`, `someValuesFrom`, `hasValue` |
| **Property characteristic** | extra `rdf:type` on the property | functional, inverseFunctional, transitive, symmetric, asymmetric, reflexive, irreflexive |
| **Value constraint** | `ontobricks:ValueConstraint` | String/regex-style checks, **not** OWL |
| **IF-THEN rule** | `ontobricks:IfThenRule` | Stored as text annotations, compiled to SQL |
| **Global DQ rule** | `ontobricks:GlobalRule` | e.g. `noOrphans`, `requireLabels` |
| **SHACL shape** | separate SHACL graph | Data quality, not OWL TBox |
| **Ontology header** | `owl:Ontology` | label, optional lang, leftover DCTERMS/PROV/`owl:versionInfo` |

Blank nodes (anonymous unions, restrictions) are **never** classes in the
designer.

---

### 4. Custom vocabulary `http://ontobricks.com/schema#`

Namespace constant: `ONTOBRICKS_NS` in `src/shared/config/constants.py`.
These predicates are **consumed** (never leftover) and are the
Databricks/product layer.

| Predicate | On | Meaning |
|---|---|---|
| `ontobricks:icon` | class, group | Emoji / visualization icon |
| `ontobricks:isGroup` | class | Marks a group class; parser excludes it from `classes` |
| `ontobricks:groupColor` | group | Studio color |
| `ontobricks:direction` | object property | `forward` / `reverse` / bidirectional (UI + graph, not OWL) |
| `ontobricks:dashboard` | class | Databricks dashboard URL |
| `ontobricks:dashboardParams` | class | JSON: map dashboard filters → `__ID__` or an attribute |
| `ontobricks:dataset` | class | JSON array of linked [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/) tables/views/metric views (legacy singular object still accepted on read) |
| `ontobricks:actions` | class | JSON: UC functions, **exactly one arg = entity local ID** |
| `ontobricks:virtualAttributes` | class | JSON: computed attrs via UC functions (same 1-arg ID contract); **not** emitted as `owl:DatatypeProperty` |
| `ontobricks:bridges` | class | JSON: cross-project bridges |
| `ontobricks:businessRules` | class | JSON: IF-THEN rule names attached to the class |
| `ontobricks:ValueConstraint` + `appliesTo` / `onAttribute` / `checkType` / `checkValue` / `caseSensitive` / `hasValueConstraint` | class | Product value checks |
| `ontobricks:GlobalRule` + `ruleName` | ontology | Graph-wide DQ (`requireLabels`, `noOrphans`) |
| `ontobricks:IfThenRule` + `antecedent` / `consequent` | ontology | Rule text |

Session-only (not always OWL): `importedFrom` on entities imported from another
context, and `reference: true` on virtual entities (mapped in the source
context; the *Mapped in \<context\>* bridge is derived at read time, never
stored). `importedFrom` holds `domain`, `version` and the source class `uri`;
on a virtual entity it also holds the frozen `instance_base` and `segment`
the source context mints instance IRIs with. Unlink drops `reference` and keeps
`importedFrom`.

Default ontology base URI (when Settings has not overridden it):
`https://databricks-ontology.com/`.

---

### 5. Attributes vs relationships (asymmetric model)

- **Attributes** live on the class (`dataProperties`). Export writes one
  `owl:DatatypeProperty` per attribute, domain = that class, range = XSD
  (`string` default; also int/decimal/bool/date/datetime/anyURI, …).
- A parallel `properties[]` entry of type `DatatypeProperty` is a **shadow**.
  If the attribute is deleted from the class, the shadow is dropped on
  save/export (the class list wins).
- **Relationships** are flat `owl:ObjectProperty`s. No relationship-level
  attributes.
- Domain/range on properties are **canonical class `name`s**
  (case-insensitive normalize). Inherited outgoing relations are computed
  (`inherited` / `inheritedFrom`).
- Datatype properties are merged onto subclasses on load
  (`OntologyParser._propagate_inherited_properties`).

XSD range aliases accepted by the generator include `string`/`text`,
`integer`/`int`, `number`/`decimal`, `float`/`double`, `boolean`/`bool`,
`date`, `datetime`, `time`, `uri`/`url`.

---

### 6. Instance identity (ABox / knowledge graph) — ID vs label again

Mapped individuals are **not** the class IRI. R2RML always mints:

```text
{base_uri}{ClassLocalName}/{id_column_value}
```

With **Instance IRI scope = Per hierarchy** (Context → Configuration → Identity), `ClassLocalName` is the root of the class's designer `parent` chain, so `Azienda ⊂ Parte` mints `…#Parte/{id}`. Classes without a parent are unchanged.

Example: `https://databricks-ontology.com/MyOrg#Customer/C-42`

| Piece | Source | Used for |
|---|---|---|
| **URI** | class local name + mapped **ID column** | graph subject, joins, uniqueness |
| **Local ID** (`__ID__`) | last path segment after `Class/` | dashboards, UC actions, virtual attributes, “open in source table” |
| **`rdfs:label`** | mapped **label column** | graph node caption, search, `requireLabels` |
| **`rdf:type`** | class IRI | typing, GraphQL, filters |

**ID is the business key in the URI; label is display.** They are independent.
A node can have a URI without a label (data quality flags it if
`requireLabels` is on).

Relationship subject/object templates **must** use the same class-local-name
segment as the entity map (the class label is not used in the URI).

`DigitalTwin.extract_local_id` strips the `Class/` prefix from the fragment
because `base_uri` normally ends in `#`, so the fragment is `Class/id`, not
the bare id.

---

### 7. Graph node types (runtime, not OWL)

The explorer is a **projection** of triples:

| Runtime node | How it is recognized |
|---|---|
| **Typed entity** | Has `rdf:type` to an ontology class; icon/color/group from that class |
| **Orphan** | Subject with no `rdf:type` (`noOrphans` rule) |
| **Literal** | Not a node; attributes hang off the entity |
| **Inferred** | Triples from OWL-RL / Simple (IF-THEN) / Complex (SPARQL) rules; shown with provenance, can be purged |
| **Group collapse** | UI grouping of types that share an `ontobricks:isGroup` class |
| **External / imported class** | Badge when the class IRI is outside the domain namespace |
| **Virtual entity instance** | Object of a local relationship whose IRI starts with a reference class's `{instance_base}{segment}/`; it has no `rdf:type` (nor attributes) in this graph, so the Explorer types it from that prefix |

`rdf:type` and `rdfs:label` are treated as **infra predicates**, not business
relationships.

---

### 8. What the parser and generator consume

**First-class (edited in Studio):**

- `rdf:type`
- `rdfs:label` (optional language tag → `label_lang`)
- `rdfs:comment` (optional language tag → `comment_lang`)
- `rdfs:subClassOf`, `rdfs:domain`, `rdfs:range`
- `skos:altLabel`
- every predicate under `http://ontobricks.com/schema#`

**Parked as `ontology.rdf_extras` (round-trip, not edited in Studio):**

`skos:definition`, `skos:editorialNote`, DCTERMS, PROV, `owl:versionInfo`,
and other named-subject annotations. Dropped if the subject is deleted or
its IRI changes.

Shape of `rdf_extras`:

```json
{
  "prefixes": {
    "skos": "http://www.w3.org/2004/02/skos/core#",
    "dcterms": "http://purl.org/dc/terms/"
  },
  "triples": [
    {
      "s": "http://example.org/onto#Customer",
      "p": "http://www.w3.org/2004/02/skos/core#definition",
      "o": "A party that buys goods.",
      "o_kind": "literal",
      "lang": "en",
      "datatype": null
    }
  ]
}
```

**Not modeled as classes:** individuals, unused named resources, blank-node
objects, bit-exact Turtle (prefix order, comments).

Implementation: `OntologyRdfExtras` (`CONSUMED_PREDICATES` +
`http://ontobricks.com/schema#` prefix).

---

### 9. Other product rules that shape the ontology

- **Class-first editor.** You design entities; OWL is a serialization of
  session JSON (`classes`, `properties`, `constraints`, `axioms`,
  `expressions`, `groups`, `if_then_rules`, `rdf_extras`).
- **Design layout** is separate from OWL (positions, views). It is
  reconciled when classes, attributes, or relationships change.
- **One parent in the designer** (`parent` / first named `subClassOf`). Extra
  named parents or annotations can survive only via extras or axioms.
- **Groups are union classes**, not SKOS collections or RDF named graphs.
- **IF-THEN is annotation + SQL**, not a full W3C IF-THEN/RIF document.
- **SHACL is a sibling artifact** (shapes file / session list), compiled to
  SQL against the triple VIEW.
- **Generate wizard** keeps a draft `id` (UUID-like) distinct from the
  minted OWL `name`, and unique normalized labels.
- **Industry import** (FIBO / CDISC / IOF / FHIR) goes through the same
  parser; conflict merge keys are **URI then name**.
- **Cross-context import** (Studio → right-click → **Add Entity**) keeps source IRIs
  (rename rewrites the local name under the source namespace), keeps the
  existing entity on a name collision unless you pick **Rename** or
  **Virtual**, keeps attributes/icon/description/parent, records
  `importedFrom`. Mappings, rules, constraints, and groups are **not** copied.
- **Virtual** entities (per-entity choice on the same import) are created in this
  context as reference classes, or convert the same-named local class, which then
  takes the source class IRI (all references to the old IRI are rewritten; the
  response and the change log carry `uri_renames`). They are
  read-only here and refuse an entity mapping. Relationships to and from them
  are created and mapped here. R2RML emits no TriplesMap for the reference class
  (an existing local entity mapping becomes inactive), keeps the relationship
  mappings, and mints the virtual end as `{instance_base}{segment}/{id}` from
  the snapshot, so both contexts share one IRI per instance. The
  *Mapped in \<context\>* bridge is derived from the snapshot; a manual bridge
  to the same context and class suppresses it.
- **Class actions and virtual attributes** take exactly one parameter: the
  entity local ID extracted from the instance URI.
- **Dashboard parameters** may bind to `__ID__` (local ID) or to a class
  attribute. Attribute values are matched case-insensitively, ignoring `_` and
  `-`; a parameter with no value is left out. The embed URL is built on the
  server for both the UI and the external API (see [Dashboards](api.md#dashboards)).

---

### 10. Code map

| Concern | Primary types |
|---|---|
| Session / CRUD | `back.objects.ontology.Ontology`, `Editor`, `ClassModel` |
| Parse / generate OWL | `back.core.w3c.owl.OntologyParser`, `OntologyGenerator`, `OntologyRdfExtras` |
| Import apply | `back.objects.ontology.Owl`, `Import` |
| Groups | `back.objects.ontology.Groups` |
| Instance URIs (R2RML) | `back.core.w3c.r2rml.R2RMLGenerator` |
| Local ID from URI | `back.objects.digitaltwin.TwinResolve.extract_local_id` |
| Namespace constants | `shared.config.constants.ONTOBRICKS_NS`, `DEFAULT_BASE_URI` |

---

## Registry import and export


OntoBricks provides two complementary ways to move domains between environments or
share them with teammates:

| Method | When to use | Where |
|--------|-------------|-------|
| **OBX UI** (`.obx` file) | Ad-hoc share, cross-tenant copy, quick backup from the browser | **Registry → Browse** → Export / Import buttons |
| **GitHub repository** | Continuous mirror of every save; restore or seed another instance from the same repo | **Settings → Configuration → GitHub**, then **Import → Load from GitHub repository** |

---

### OBX Export / Import (Browser UI)

Available from **Registry → Browse** via the **Export** and **Import** buttons
(Admin role required for Import).

#### Export

1. Click **Export** on the Registry → Browse page.
2. Check the domains you want to include.
3. For each domain choose a version mode:
   - **Latest** — only the most recent version
   - **Active** — only the version currently marked as the API/MCP active version
   - **All** — every version
   - **Choose…** — pick individual versions by checkbox
4. Click **Download** — the browser downloads `ontobricks-YYYY-MM-DD.obx`.

The `.obx` file is a JSON envelope carrying an integer `format_version` field
(current: 1) plus the `ontobricks_version` that produced it, enabling a safe
upgrade path if the format changes in future releases.

#### Import

1. Click **Import** on the Registry → Browse page.
2. Select the `.obx` file. A spinner shows while OntoBricks reads the archive.
3. In the preview, uncheck any domain you do not want to import. Checked
   domains are selected by default; the header checkbox toggles them all.
4. Review or change **Import as** for each selected domain. Names use
   CamelCase alphanumeric syntax (for example, `ClaimsArchive`).
5. When **Import as** targets an existing domain, choose **Skip** or
   **Add missing versions**. Existing local versions are never replaced.
   Only version numbers that do not exist locally are written; the highest
   newly written version starts as **DRAFT**. When the import name differs
   from the source folder, Import creates a separate domain under the new
   name; its highest imported version starts as **DRAFT**, and older
   imported versions keep their status. Renamed imports rewrite every
   ontology URI from the source base URI to the new auto base URI.
6. Click **Import**. The result lists any versions that were skipped
   because they already existed.

Renamed imports regenerate the ontology base URI from the configured default
and the new name, and rewrite class, property, SHACL, and mapping URIs to
match. Ontology, mappings, settings, and the versions present in the file
are copied, but graph data, build state, and uploaded documents are not.
Build the new domain before using its graph.

> **Note:** The 50 MB upload cap protects the in-memory parse. For larger
> registries, export domains in batches from Registry → Browse or use the
> GitHub mirror (see [Large registries](#large-registries)).

### Load from GitHub repository

Operator setup lives in the [User Guide — GitHub](user-guide.md#configuration--github-repository-mirror).
Once **Settings → Configuration → GitHub** points at a claimed repository:

1. Open **Registry → Browse → Import**.
2. Click **Load from GitHub repository** instead of picking a `.obx` file.
3. OntoBricks reads the JSON tree (`GET /settings/github/obx`) and opens the
   same Skip / Add missing versions / Rename preview as a file import.
4. Confirm **Import**. Turtle files (`.owl.ttl`, `.r2rml.ttl`, `shacl.ttl`)
   are ignored; [Lakebase](https://docs.databricks.com/aws/en/oltp/) is written from the JSON sources.

The GitHub token must already resolve ([Databricks secret](https://docs.databricks.com/aws/en/security/secrets/) or
`ONTOBRICKS_GITHUB_TOKEN`). A GitHub outage does not affect an already-loaded
domain; it only blocks this restore path and background pushes.

---

### Listing domains (Registry → Browse)

To see what is available to export or restore, open **Registry → Browse**.
That page is the live registry inventory: it shows the **domain organisation**
(each domain folder and its versions), including Latest / Active markers. Use
that tree when choosing domains for an OBX export, or inspect the same
organisation in the claimed GitHub mirror.

The in-app Help Center catalogues product guides (User Guide, Advanced
features, …). Registry → Browse remains the place to list domains and versions
in *this* environment.

### Large registries

The OBX import path caps uploads at **50 MB**. For larger registries:

1. Export **one domain (or a small batch)** at a time from Registry → Browse —
   use the domain organisation list to select subsets.
2. Or configure the **GitHub mirror** and restore via **Import → Load from
   GitHub repository** (no `.obx` upload size limit on that path).
3. After import, **rebuild** the knowledge graph in the target environment
   (graph materializations and Knowledge Store documents are not carried in
   OBX).

### Comparison of export/import methods

| Capability | OBX UI (Registry → Browse) | GitHub mirror |
|------------|----------------------------|---------------|
| No terminal required | **Yes** | **Yes** |
| Per-domain conflict resolution UI | **Yes** | **Yes** (same import preview) |
| Version-mode selector | **Yes** (Latest/Active/All/Choose) | All versions present in the repo |
| Handles large registries (>50 MB) | Split by domain / batch export | GitHub API (no `.obx` upload) |
| Suitable for CI/CD pipelines | No | Reviewable git history; not a job runner |
| Includes document attachments | No (re-upload in the target) | No (JSON + generated Turtle only) |
| Transfers permissions | No | No |
| Continuous on every save | No | **Yes** (optional) |
| Lists domain organisation | **Yes** (Browse tree) | **Yes** (mirrored tree) |

The OBX UI is the easiest option for ad-hoc or cross-tenant transfers. The
GitHub mirror is the continuous backup and review surface. For automated
promotion without a terminal CLI, prefer the GitHub mirror or scripted calls
to the OBX export/import HTTP APIs used by Registry → Browse.

---


## Cohort discovery


Cohort Discovery turns the question *"which entities travel together?"* into a
deterministic, explainable, idempotent rule that any business user can author,
preview, materialise, and re-run.  It complements — not replaces — the
existing reasoning engines (OWL 2 RL, Simple/IF-THEN, Complex/SPARQL CONSTRUCT
rules); cohort rules live in their own slot
(`ontology.cohort_rules`) and never interfere with W3C standard reasoning.

This document is the canonical user/developer reference.  The release-
requirement specification that drove the implementation lives at
`releasereq/cohort_design.md` (not shipped in this repository).

---

### 1. Mental model

A cohort is a set of entities that:

1. belong to the same **target class** (e.g. `:Person`),
2. are **linked together** through some bridging entity (e.g. they share a
   `:Project` reachable through `:assignedTo`), and
3. all satisfy the same **compatibility policies** (e.g. their `:status`
   equals `Exempt`, or every member shares the same `:department`).

The user writes this as a **CohortRule** in five small sections.  The engine
runs it, produces deterministic cohort URIs, and writes the result either
into the graph viewer (as `:inCohort` triples) or into a [Unity Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/)
Delta table — or both.

---

### 2. Authoring a rule (UX)

In **Intelligence → Configuration → Cohorts**, open the **Design** tab.  The form has five
sections, each with live feedback:

1. **Identity** — *Rule name* + optional *Description*.  The internal id is
   slug-derived from the name (e.g. `Exempt staffing pool` →
   `exempt_staffing_pool`).
2. **What are we grouping?** — pick a target class from the ontology.  The
   counter to the right shows live instance counts in the graph.
3. **When are two members linked?** — zero-or-more *shared-resource
   paths*.  Each path is an ordered chain of hops starting from the
   source class; the **last hop's target** is the entity two members
   must reach to be considered linked.  Most cohorts only need a 1-hop
   path (e.g. `Person —assignedTo→ Project`), but you can click
   *Add hop* to chain hops — for example
   `Person —assignedTo→ Project —governedBy→ ComplianceType` lets you
   say *"two persons are linked when they work on projects governed by
   the same compliance type"* without materialising an intermediate
   predicate.

   The dropdowns are **dependent at every hop**: each hop's source is
   locked (it's either the rule's source class or the previous hop's
   target).  The `via` list shows only object properties whose
   `domain = <hop source>`, and is further narrowed to those with
   `range = <target_class>` once a target is picked.  The
   `target_class` list is disabled until `via` is picked, then filtered
   to that property's range.  Editing a hop propagates downstream: the
   next hop's source pill updates and its dropdowns re-filter.

   When you add more than one path, choose **ANY** (union) or **ALL**
   (intersection) to combine them.  The link-edge counter shows how
   many candidate edges are produced live.

   Each hop also carries an optional **where filter** (the funnel icon
   next to *shared* shows the count). Use it to constrain a hop's
   *target* node by its own attributes — *"… → ComplianceType where
   complianceTypeId = 'Individual'"* attaches the constraint to the
   compliance type itself, instead of misusing rule-level
   compatibility (which only filters the source class). This is the
   correct fix when a multi-hop preview returns *"0 cohorts"* despite a
   path that would clearly match data: the constraint usually lives on
   a node along the path, not on the source. The same four primitives
   are available — `equals`, `in any`, `between` — minus `same value`,
   which is a pairwise edge constraint and meaningless on a single
   node. Missing values still drop the candidate by default; use the
   filter's `Allow missing` toggle (in the JSON payload, not yet on
   the form) to opt out.
4. **Compatibility policies** — zero-or-more constraints from this menu:
   * **Same value of `<property>`** (every member shares the same value).
   * **`<property>` equals `<value>`** (per-member literal).
   * **`<property>` in any of `<list>`** (per-member set membership).
   * **`<property>` between `<min>` and `<max>`** (per-member numeric range).
   The match-count badge shows surviving members live.  The picker next to
   `value_equals` calls `/dtwin/cohorts/sample-values` so users can pick
   actual values from the graph instead of guessing.
5. **Group type** — *Connected* (transitive: A↔B and B↔C ⇒ {A,B,C}) or
   *Strict* (clique: every pair must be linked directly).  Plus a
   *Minimum cohort size* knob (default 2).

The sticky **action bar** at the bottom of the form lets you:

| Button | What it does |
|---|---|
| **Preview** | Runs `/dtwin/cohorts/dry-run` and switches to the **Preview** tab (no writes). |
| **Save** | `POST /dtwin/cohorts/rules` — versioned with the domain (works in both Volume and [Lakebase](https://docs.databricks.com/aws/en/oltp/) modes). |
| **Materialise** | Opens a small modal confirming what gets written. Idempotent per rule. |
| **Configure outputs** | Toggle graph triples on/off and configure the optional Unity Catalog Delta target. |
| **View JSON** | Inspect the canonical `CohortRule` payload. |

> **Large graphs.** The live counters (class count, node count, edge count),
> the *Trace path* button and the sample-values picker read the whole graph
> into the app, so they are bounded: above **100,000 triples** (checked with a
> cheap `COUNT`, cached for 30 s) they return `too_large` instead of loading
> the graph. The counters then show `—` with a tooltip, the trace panel says the
> graph is too large to trace live, and the picker lets you type a value
> manually. If the size check itself fails, the preview falls back to the
> unbounded load and a warning is logged. **Preview cohorts**, **Why?** and
> **Materialise** are not bounded by this guard yet; pushing the counts down to
> SQL and running builds asynchronously is tracked in
> [#248](https://github.com/databrickslabs/ontobricks/issues/248).

The Preview tab's **Why? / Why not?** explainer accepts a member URI and
returns a per-stage breakdown — class membership, surviving compatibility
constraints, edge presence, final cohort.  Perfect when a stakeholder
asks *"why isn't Alice in the pool?"*.

The **Trace path** button on the Preview tab is the corresponding
*"why are there 0 cohorts?"* tool. Click it and the engine instruments
each link's path with per-hop counters:

| Column | Meaning |
|---|---|
| `in` | distinct nodes at hop entry (after Stage 3a survivors) |
| `raw` | outbound edges traversed via the hop's `via` predicate |
| `drop` | neighbours rejected — split between `target_class` (type filter) and `where` (hop filter) on hover |
| `out` | distinct surviving neighbours fed into the next hop |

The first hop where `out` collapses to 0 highlights itself in red,
and the diagnostic line below the table reads off the most likely
cause — wrong predicate URI, wrong target class URI, or a misconfigured
hop `where` filter (case-sensitive value, missing `allow_missing`,
etc.). This turns the silent *"0 cohorts, 0 of N members grouped"*
symptom into a one-glance pinpoint.

---

### 3. Output destinations

A cohort run can write to **graph triples**, a **Unity Catalog table**, or
both — the two outputs are independent and idempotent.

#### 3.1 Graph triples (always available)

For each cohort `c` produced by rule `r`:

```
<cohort_uri>  rdf:type             :Cohort
<cohort_uri>  rdfs:label           "<rule.label> — cohort #N"
<cohort_uri>  :fromRule            "<rule.id>"
<cohort_uri>  :cohortSize          "<size>"
<member_uri>  :inCohort            <cohort_uri>     # one per member
```

`<cohort_uri>` is `<base_uri>/cohort/<rule_id>/c-<sha256(sorted(members))[:8]>` —
a content-hash URI.  Same membership ⇒ same URI across runs (stable join
key in BI tools, Sigma, GraphQL).  Different membership ⇒ new URI; old
ones are deleted on re-materialise.

#### 3.2 Unity Catalog Delta table (optional)

When the rule's `output.uc_table` is set, materialisation creates (if
needed) and populates a Delta table with this schema:

| column | type | notes |
|---|---|---|
| `rule_id` | STRING | partition key |
| `rule_label` | STRING | |
| `cohort_id` | STRING | local fragment, e.g. `c-3f2a91b6` |
| `cohort_uri` | STRING | full URI |
| `cohort_idx` | INT | sequence within the run |
| `cohort_size` | INT | |
| `member_uri` | STRING | |
| `member_id` | STRING | local name |
| `member_label` | STRING | best-effort `rdfs:label` |
| `domain_name` | STRING | |
| `domain_version` | STRING | |
| `materialised_at` | TIMESTAMP | |

Re-runs are idempotent: `DELETE FROM <fq> WHERE rule_id = ?` then
`INSERT`.  The table is partitioned by `rule_id` so multiple rules can
share one table cheaply.

The **Configure outputs** modal exposes two safety nets:

* **Auto-pick** (`/dtwin/cohorts/uc/suggest-target?rule_name=…`) —
  proposes catalog/schema from the domain settings, source-table
  metadata, or registry (falling back to a literal `cohorts` schema),
  and `table_name = cohorts_<snake_rule_name>` so the table reads as
  `cohorts_exempt_staffing_pool` for a rule named `ExemptStaffingPool`.
  When `rule_name` is omitted (legacy callers) the table falls back to
  `cohorts_<domain_slug>`.
* **Test write access** (`/dtwin/cohorts/uc/probe-write`) — runs a
  three-step read-only probe (catalog → schema → table) so users find
  out about a missing privilege *before* clicking Materialise.

---

### 4. Persistence (where rules live)

Cohort rules live alongside Simple (IF-THEN) / Complex (SPARQL) rules in
`session.ontology.cohort_rules`.  They are versioned and persisted by the
existing registry layer:

* **Volume mode** — written into `versions/V<N>.json` on the Unity Catalog
  Volume next to the rest of the ontology payload.
* **Lakebase mode** — shredded into the `ontology` JSONB column of the
  `<schema>.domain_versions` Postgres table; the registry layer is
  rule-agnostic, so no schema migration was needed.

In-memory access goes through `DomainSession.cohort_rules` (property +
setter, mirroring `sparql_rules`).  `export_for_save()` includes the
list automatically.  Activating an older domain version reloads its
historical rules transparently.

---

### 5. The algorithm

The engine (`back/core/graph_analysis/cohort/CohortBuilder.py`) is **backend-
agnostic**: it talks to the triplestore exclusively through
`store.query_triples(graph_name)` and `store.insert_triples(...)`, which
work on every supported backend (Delta + Spark SQL, Lakebase Postgres SQL,
or any future Cypher / Gremlin engine added through `GraphDBFactory`). All
higher-level filtering, edge construction, and grouping happens in pure
Python — same approach as `CommunityDetector`.

The pipeline has six stages, in order:

```
1. List class members         (subjects with rdf:type = class_uri)
2. Fetch attribute values     (one pass over triples, indexed per property)
3a. Apply node filters         (value_equals / value_in / value_range)
3b. Build candidate edges      (members sharing a bridging entity, per link)
4. Apply edge filters         (same_value)
5. Run NetworkX grouping      (connected_components OR find_cliques)
6. Rank, hash, materialise    (sort by size, content-hash URIs, write)
```

`CohortBuilder` exposes **per-stage helpers** consumed by the live
counters and the Why? explainer:

| Helper | Purpose |
|---|---|
| `count_class_members(class_uri)` | Section 2 counter. |
| `count_link_edges(class_uri, links, combine)` | Section 3 counter. |
| `count_matching_nodes(class_uri, compatibility)` | Section 4 counter. |
| `sample_property_values(class_uri, property_uri, limit)` | `value_equals` picker. |
| `explain_membership(rule, target_uri)` | Why? / Why not? per-stage trace. |

For algorithmic detail (SQL dispatch, complexity, schema-drift handling,
worked example), see
`releasereq/cohort_design.md` §9 (not shipped in this repository).

---

### 6. Idempotency guarantees

A re-materialise of a saved rule:

1. Wipes the rule's old graph triples via
   `store.delete_cohort_triples(table, prefix, in_cohort)` — the cohort
   URI prefix is `<base_uri>/cohort/<rule_id>/`, and the predicate is
   `:inCohort<RuleId>` (rule-scoped, so multiple rules can co-exist in
   the same graph without sharing a predicate column).  SQL backends use
   `DELETE FROM ... WHERE subject LIKE 'prefix%' OR (predicate =
   '<inCohort<RuleId>>' AND object LIKE 'prefix%')` on every shipped engine
   (Spark SQL on Delta, Postgres SQL on Lakebase). A future Cypher /
   Gremlin engine can override `delete_cohort_triples` to provide its own
   native pass.
2. Wipes the rule's old Delta-table partition via
   `DELETE FROM <fq> WHERE rule_id = ?`.
3. Re-inserts fresh rows — content-hash URIs are stable, so unchanged
   cohorts keep their identity even though they were deleted/re-inserted.

Multiple concurrent runs of *different* rules are safe (they touch
disjoint URI prefixes / partitions).

---

### 7. Worked examples

#### 7.1 Consulting — Exempt staffing pool

> "Find people who can be staffed together: same project AND all
> Exempt." — Acme Consulting

* **Class**: `:Person`.
* **Linked when**: share a `:Project` via `:assignedTo`.
* **Compatibility**: `:status` *equals* `Exempt`.
* **Group type**: Connected; min size 2.

A graph with Alice/Bob (P1, Exempt), Carol (P1, Non-Exempt),
Dave/Eve (P2, Exempt), Frank (P3, Exempt), and Bob bridging P1 and P3
yields **two cohorts**: `{Alice, Bob, Frank}` (3 members, connected via
P1↔P3 through Bob) and `{Dave, Eve}` (2 members).  Carol is dropped at
Stage 3a because her `:status` is `Non-Exempt`.

#### 7.2 Healthcare — Co-treated patient cohort

> "Patients seen by the same doctor in the same period, with the same
> primary diagnosis."

* **Class**: `:Patient`.
* **Linked when**: share a `:Doctor` via `:treatedBy` AND share a
  `:Visit` via `:hasVisit` (combine = ALL).
* **Compatibility**: `:primaryDiagnosis` *same value*; `:visitDate`
  *between* (clinic study window).
* **Group type**: Strict; min size 3.

Output to a `cohorts.<study_name>` UC table for downstream BI / cohort
matching analysis.

#### 7.3 Manufacturing — Co-located machine cluster

> "Machines on the same shop floor with the same firmware band."

* **Class**: `:Machine`.
* **Linked when**: share a `:ShopFloor` via `:locatedIn`.
* **Compatibility**: `:firmwareVersion` *in any of* `["v3.4", "v3.5"]`.
* **Group type**: Connected; min size 5.

Re-runs nightly into both the graph (so MES dashboards can pivot via
`:inCohort`) and a UC Delta table partitioned by `rule_id`.

#### 7.4 Education — Course-cohort recommender

> "Students who can take the same elective track."

* **Class**: `:Student`.
* **Linked when**: share a `:Course` via `:enrolledIn`.
* **Compatibility**: `:program` *same value*; `:yearOfStudy` *value
  range* min 2 max 4.
* **Group type**: Connected; min size 4.

Materialise into the graph only — the recommender simply queries
`:inCohort` to suggest electives.

#### 7.5 Compliance — Same-policy people (multi-hop path + hop where)

> "People who work on Individual-compliance projects."

* **Class**: `:Person`.
* **Linked when**: 2-hop path
  `Person —assignedTo→ Project —governedBy→ ComplianceType`
  (terminal = `ComplianceType`), with a **per-hop where** on the
  terminal: `complianceTypeId equal to "Individual"`.
* **Compatibility**: none (the hop where already segments — putting
  `complianceTypeId = "Individual"` in rule-level compatibility would
  silently filter every Person, since `complianceTypeId` lives on
  `ComplianceType`, not `Person`).
* **Group type**: Connected; min size 2.

Two persons land in the same cohort whenever any pair of their projects
is governed by the same Individual-typed `ComplianceType`. Drop the
`where` to get the broader "same compliance type, whatever it is"
variant. Useful for building training-cohort lists or quarterly review
groups without having to materialise a `:hasCompliance` predicate on
`:Person`.

---

### 8. API summary

Endpoints (all under `/dtwin/cohorts/*`, session-scoped):

| Method + path | Purpose |
|---|---|
| `GET  /rules` | List saved rules. |
| `POST /rules` | Validate and upsert a rule (BUILDER role). |
| `DELETE /rules/{rule_id}` | Delete a rule (BUILDER role). |
| `POST /dry-run` | Run engine without writing. |
| `POST /materialize` | Re-run + write outputs (BUILDER role). |
| `GET  /preview/class-stats?class_uri=…` | Live class-instance count. |
| `POST /preview/counters` | All live counters (class / matching / edges) from one shared graph load — what the designer calls on every edit. |
| `POST /preview/edge-count` | Live link-edge count. |
| `POST /preview/node-count` | Live matching-member count. |
| `POST /preview/path-trace` | Per-hop frontier diagnostic (powers the *Trace path* button on the Preview tab). |
| `POST /sample-values` | Distinct property values for a `value_equals` picker. |
| `POST /explain` | Why? / Why not? for one member URI. |
| `GET  /uc/suggest-target` | Auto-pick UC catalog/schema/table_name. |

**Live-preview safeguards.** The `/preview/*`, `/sample-values` and `/explain`
routes load the graph into app memory, so they are guarded
(databricks-labs/ontobricks#248, #323):

- Concurrent requests for the same graph share **one** triple load (single-flight,
  ~30 s TTL, at most two graphs retained); materialising a rule drops it.
- A cheap `COUNT` runs first. Above the cap — or if the count fails — the route
  returns `too_large` (`size_unknown` when the count failed) instead of loading.
- At most a few previews compute at once; extra requests wait up to 5 s, then get
  `{"busy": true}` and the UI keeps its previous value.

| Environment variable | Default | Effect |
|---|---|---|
| `ONTOBRICKS_COHORT_PREVIEW_MAX_TRIPLES` | `100000` | Triple cap above which live previews are disabled. |
| `ONTOBRICKS_COHORT_PREVIEW_CONCURRENCY` | `2` | Max live-preview computations running at once per app process. |
| `POST /uc/probe-write` | Read-only 3-step permission probe. |

The JSON contract is documented inline in
`api/routers/internal/dtwin.py` and tested in
`tests/test_dtwin_cohort.py`.

---

### 9. Stage 2 — natural-language rule generation

A dedicated agent (`agents/agent_cohort/`) translates prompts like
*"find consultants who can be staffed together — exempts only with
exempts"* into a validated `CohortRule` JSON via OpenAI-compatible
tool-calling against the active session's ontology + graph.

#### 9.1 Tools (read-only except `propose_rule`, which only validates)

| Tool | Wraps |
|---|---|
| `list_classes()` | `GET /ontology/get-loaded-ontology` (compact: uri, label, n data props) |
| `list_properties_of(class_uri)` | same endpoint, sliced to one class (data + object properties) |
| `count_class_members(class_uri)` | `GET /dtwin/cohorts/preview/class-stats` |
| `sample_values_of(class_uri, property_uri, limit)` | `POST /dtwin/cohorts/sample-values` |
| `propose_rule(rule)` | client-side `CohortRule.validate()`; on success, parks the canonical dict on the engine context |
| `dry_run(rule)` | `POST /dtwin/cohorts/dry-run` (cluster body trimmed to top 5 sizes) |

Stage 2 reuses every Stage 1 endpoint as the agent's toolbox — there is
no parallel pipeline. The agent **never writes**; the user reviews and
edits the proposed rule in the same form before clicking *Save* or
*Materialise*.

#### 9.2 Workflow

The system prompt constrains the agent to:

1. `list_classes()` to anchor on a real class URI.
2. `count_class_members(class_uri)` to confirm the class has data.
3. `list_properties_of(class_uri)` to discover datatype properties (for
   compatibility) and object properties (for `links[].via`).
4. `sample_values_of(...)` for each `value_equals` / `value_in` literal
   so the constants match the data's casing/spelling exactly.
5. `propose_rule(rule)` to validate and register the candidate. On
   `valid=false`, the agent reads the errors and re-proposes.
6. (Optional) `dry_run(rule)` exactly once to surface cluster stats.
7. Reply with a short markdown explanation. The form is the interface;
   the JSON is hydrated into it automatically.

If the prompt is too vague to pick a class, the agent asks one short
clarifying question instead of guessing.

#### 9.3 API

```
POST /dtwin/cohorts/agent
{
  "prompt":  "find consultants who can be staffed together",
  "history": []
}

→ {
    "success": true,
    "rule":    { ... validated CohortRule ... } | null,
    "reply":   "...short markdown explanation...",
    "tools":   [{"name": "list_classes", "duration_ms": 12}, ...],
    "iterations": 4,
    "usage":   {"prompt_tokens": ..., "completion_tokens": ...}
}
```

When `rule` is `null` the agent could not assemble a valid rule and the
`reply` carries the (likely clarifying) follow-up question.

#### 9.4 UX

The Cohorts page exposes a single-line prompt input above the form
(*"Describe the cohort you want"*) plus a *Generate rule* button. On
success:

* the form is hydrated with the proposed rule (class, links,
  compatibility, group type, min size),
* the rule lands as a **draft** (no `activeRuleId`) — saving is an
  explicit user click,
* a collapsible *Agent trace* shows the tool-call order, durations,
  iterations, and token usage so users can audit what the agent did.

#### 9.5 Safety

* No write-side tools — the agent cannot save, materialise, or modify
  the ontology/graph.
* All validation runs server-side via `CohortRule.from_dict()` +
  `CohortRule.validate()`. Invalid output never reaches the form.
* The agent reuses the same session cookies + Databricks-Apps headers
  as the request, so loopback tool calls go through
  `PermissionMiddleware` as the same user (no privilege escalation).
* Iteration cap (10) protects against infinite loops; tools that fail
  return a JSON `{error}` payload so the LLM can self-correct.

See `releasereq/cohort_design.md` §12 for the full design and
`agents/agent_cohort/` for the implementation.
