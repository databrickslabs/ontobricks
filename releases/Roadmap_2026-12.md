# OntoBricks — Product Roadmap

> **Version:** 0.9.4 shipping → 0.10.0 closing → 0.11.0 next → 0.12.0 and beyond<br>
> **Last updated:** 2026-12-01<br>
> **Status:** Living vision — direction of travel, not a delivery contract<br>
> **Scheduling policy:** themes and sequencing are directional. Milestone dates
> quoted below are the targets set on the GitHub milestones; they are not
> delivery commitments.<br>
> **Source of truth for execution:** GitHub Project
> [OntoBricks](https://github.com/orgs/databrickslabs/projects/28) and the
> repository milestones (v0.9.4, v0.10.0, v0.11.0, v0.12.0). This file is the
> customer-facing synthesis of that board. Earlier editions were built from the
> Asana board *OntoBricks-Product*; its items have been migrated to GitHub issues.

> **Disclaimer:** This roadmap represents the current product direction and
> planned investments as of the date above. It is provided for informational
> purposes only and is subject to change at any time without notice. The
> features, ordering, and priorities described here are aspirational and do
> not constitute a commitment, promise, or legal obligation to deliver any
> specific functionality. Actual releases may differ materially from what is
> described here.

> **Supersedes** `releases/Roadmap_2026-11.md` (November 2026 living document).

---

## Executive Summary

OntoBricks is a Databricks-native semantic engineering platform. Teams design
OWL ontologies, map Unity Catalog data, build interchangeable Lakehouse /
Lakebase / Neo4j knowledge graphs, apply rules and reasoning, and publish
governed graph capabilities through REST, GraphQL, Graph Chat, and MCP.

December is a **release month**. Two releases are in flight, and the 0.11.0
line opens behind them:

1. **v0.9.4 — shipping** (milestone target 2026-12-04). A patch on 0.9.3 that
   makes OWL-axiom and business-rule reasoning actually reach the graph, bounds
   the cohort designer on large graphs, makes Graph Chat honour its Depth
   setting, and fixes the views-only status count. See
   `releases/ReleaseNotes_V0.9.4.md`.
2. **v0.10.0 — closing** (milestone target 2026-12-18). The Intelligence /
   What-if Simulation, Mapping Studio, Business Rules and GraphDB-capability
   line. Every item on the board for this milestone is done; two pull requests
   (Ontology Evolve and UI internationalisation) are still open against it.
3. **v0.11.0 — next** (milestone target 2027-01-29). 22 open items, one in
   progress (Marketplace deployment). The themes are decision-grade analytics,
   authoring reuse, document-driven knowledge, and platform control.
4. **v0.12.0 — toward GA** (milestone target 2027-02-18). Ecosystem connectors,
   Ontos exchange, governance, scale and federation.

---

## December at a glance

| Milestone | Target (GitHub) | Open | Closed | State |
| --- | --- | --- | --- | --- |
| **v0.9.4** | 2026-12-04 | 5 | 4 | Four open issues are labelled *Solved* and close with the release; [#248](https://github.com/databrickslabs/ontobricks/issues/248) stays open for SQL pushdown and async builds |
| **v0.10.0** | 2026-12-18 | 2 | 6 | Board items done; two open pull requests (below) |
| **v0.11.0** | 2027-01-29 | 22 | 0 | 1 in progress, 18 to do on the board, 3 newer follow-ups |
| **v0.12.0** | 2027-02-18 | 11 | 3 | Exploration and design items; 3 closed |

**Board snapshot (GitHub Project, 37 items):** 29 to do, 1 in progress,
7 done. The in-progress item is **Marketplace integration/deployment**.

---

## Available now — v0.9.4

A patch release on v0.9.3. No registry schema migration and no breaking MCP
tool names.

| Theme | What it delivers |
| --- | --- |
| **OWL axioms drive reasoning** | A self `propertyChain` marks a property transitive; `owl:inverseOf` expands to the missing reverse triples (Delta and Lakebase; Neo4j logs a no-op) — [#237](https://github.com/databrickslabs/ontobricks/issues/237) |
| **Rule outputs fully materialised** | SWRL / Decision Table / Aggregate triples with literal objects are no longer dropped; Aggregate rules type their *Result entity* — [#236](https://github.com/databrickslabs/ontobricks/issues/236), [#247](https://github.com/databrickslabs/ontobricks/pull/247) |
| **No double write on Lakehouse** | *Write to Delta* plus *Append to graph* on the same `…_inferred` target now runs one replace-write — [#246](https://github.com/databrickslabs/ontobricks/pull/246) |
| **Cohort designer bounded** | Live counters, trace path and sample values no longer load the whole graph above 100,000 triples — [#249](https://github.com/databrickslabs/ontobricks/pull/249); SQL pushdown and async builds remain in [#248](https://github.com/databrickslabs/ontobricks/issues/248) |
| **Graph Chat Depth is a hard limit** | Truncated results are flagged instead of presented as complete — [#252](https://github.com/databrickslabs/ontobricks/issues/252) |
| **Views-only triple count** | The Build page reports the real count instead of `Triples: 1`, and says *count not available* when it cannot know — [#250](https://github.com/databrickslabs/ontobricks/issues/250) |
| **Search cache default** | Off by default for Lakehouse *Views only*, with a warning when enabled |
| **MCP legacy connection switch** | `MCP_LEGACY_CONNECTION` restores pre-0.9.2 `x-forwarded-*` forwarding for deployments that depend on it |

Still open from [#250](https://github.com/databrickslabs/ontobricks/issues/250):
Explorer search matches entity **labels and IDs only**. Searching by the value
of a mapped attribute is a separate enhancement (see *Backlog* below).

---

## Closing — v0.10.0

Product-complete on the board; the operator release is the 2026-12-18 target.

| Theme | What it delivers |
| --- | --- |
| **Intelligence menu** | Configuration / Discovery / Simulation, with Analytics under Intelligence |
| **What-if Simulation** | Copy-on-write sandboxes, hypothetical facts (including a natural-language agent), inference against a sandbox, public Simulation API |
| **Pattern & community detection** | Databricks jobs with UC snapshots and an Intelligence UI |
| **Mapping Studio consolidation** | Mapping under Graph/Build; Auto-Map and Diagnostics as modals |
| **Knowledge Pages + Genie/Domains** | Genie Pages and Databricks Domains as Generate context |
| **Business Rules overhaul** | Simple / Complex rules, SPARQL-CONSTRUCT→SQL, import/export, rule assistant |
| **Ontology Sanity Checks** | Advisory schema lint with propose-then-apply autofix for orphans |
| **GraphDB capability interfaces** | Delta / Lakebase / Neo4j behind shared capability interfaces |
| **Entity import** | *Link to source* reference classes and automatic bridges ([#283](https://github.com/databrickslabs/ontobricks/issues/283)) |
| **Fixes** | Simulation Explorer no longer resurrects a removed triple ([#215](https://github.com/databrickslabs/ontobricks/issues/215)); UC three-level names in mapping SQL ([#214](https://github.com/databrickslabs/ontobricks/issues/214)) |

### Still open on the v0.10.0 milestone

Both are pull requests under review, not committed deliverables.

- **Ontology Evolve** — [#244](https://github.com/databrickslabs/ontobricks/pull/244)
  (design in [#243](https://github.com/databrickslabs/ontobricks/issues/243)),
  contributed by @Praneeth16. For a question a version cannot answer, show what
  is missing, propose a typed fix, and test it before saving.
- **English / Korean UI internationalisation** —
  [#196](https://github.com/databrickslabs/ontobricks/pull/196), contributed by
  @SimyungYang. A client-side i18n layer with a Korean dictionary; changes were
  requested and the branch needs a rebase before it can land.

---

## Next — v0.11.0

22 open items, grouped by theme. Ordering is thematic, not a delivery schedule.

### Intelligence and build economics

- **Relationship Prediction** ([#265](https://github.com/databrickslabs/ontobricks/issues/265)) —
  type-aware structural link prediction as an Intelligence Discovery capability;
  Databricks job plus UC snapshot; no automatic write-back of edges.
- **Incremental Triple Materialization** ([#255](https://github.com/databrickslabs/ontobricks/issues/255)) —
  builds whose cost tracks what changed (full → incremental → microbatch).

### Authoring quality and reuse

- **Ontology Sanity Checks autofix engine** ([#258](https://github.com/databrickslabs/ontobricks/issues/258)) —
  interactive preview, selective apply, audit and undo.
- **Arrows.app schema import tab** ([#257](https://github.com/databrickslabs/ontobricks/issues/257)).
- **First-class Enumeration attribute type** ([#261](https://github.com/databrickslabs/ontobricks/issues/261)).
- **Reuse existing terms instead of redefining them** — the
  [#126](https://github.com/databrickslabs/ontobricks/issues/126) umbrella, now split into
  a Studio term picker ([#285](https://github.com/databrickslabs/ontobricks/issues/285)),
  one property across several domain/range pairs with locked reused IRIs
  ([#286](https://github.com/databrickslabs/ontobricks/issues/286)), and bundled SKOS /
  DCTERMS / PROV-O import modules ([#287](https://github.com/databrickslabs/ontobricks/issues/287)).
- **Integration ontologies** ([#42](https://github.com/databrickslabs/ontobricks/issues/42)) —
  honour `owl:imports`; waiting for reporter input.
- **Virtual attributes in rules** ([#260](https://github.com/databrickslabs/ontobricks/issues/260)) and
  **promoting a virtual attribute to a build-computed data property**
  ([#266](https://github.com/databrickslabs/ontobricks/issues/266)).
- **Plain-language authoring and document-based generation for Business Rules
  and Data Quality** ([#251](https://github.com/databrickslabs/ontobricks/issues/251)).

### Knowledge from documents and Genie

- **Unstructured Document Ingestion** ([#281](https://github.com/databrickslabs/ontobricks/issues/281)) —
  extract entities, attribute values and relationships from documents already in
  the Knowledge Store, following the domain's existing ontology.
- **Genie Pages write-back** ([#282](https://github.com/databrickslabs/ontobricks/issues/282)) —
  create and update Genie Pages from the ontology design, the "write" half of
  the Genie exchange that 0.10.0 started on the read side.

### Collaboration and UX

- **Share a Graph Chat conversation with other users of the domain**
  ([#219](https://github.com/databrickslabs/ontobricks/issues/219)).
- **Unsaved-changes guard across all workspaces**
  ([#259](https://github.com/databrickslabs/ontobricks/issues/259)).

### Platform control and distribution

- **Marketplace integration/deployment** ([#256](https://github.com/databrickslabs/ontobricks/issues/256)) —
  **in progress**; a publish workflow for the marketplace branch is in draft
  ([#284](https://github.com/databrickslabs/ontobricks/pull/284)).
- **Admin-selectable LLMs in Settings** ([#254](https://github.com/databrickslabs/ontobricks/issues/254)).
- **Domain storage isolation** design spike and schema scoping
  ([#262](https://github.com/databrickslabs/ontobricks/issues/262)).
- **External API & MCP** — dashboards, actions and datasets endpoints
  ([#264](https://github.com/databrickslabs/ontobricks/issues/264)).
- **Industry standards import**, first batch QUDT and PROV-O
  ([#263](https://github.com/databrickslabs/ontobricks/issues/263)).

---

## Toward GA — v0.12.0 and later

11 open items on the milestone, all exploration or design-first.

- **Ontos integration** ([#268](https://github.com/databrickslabs/ontobricks/issues/268)) —
  bidirectional exchange once the external API, auth and conflict model are
  validated.
- **Ecosystem connectors** ([#267](https://github.com/databrickslabs/ontobricks/issues/267)) —
  graph-store connectors on the existing factory.
- **Governance & access control** ([#271](https://github.com/databrickslabs/ontobricks/issues/271)) and
  **External surface expansion** ([#277](https://github.com/databrickslabs/ontobricks/issues/277)).
- **Scale, deploy & federation** ([#270](https://github.com/databrickslabs/ontobricks/issues/270)) and
  **Domain storage isolation** delivery ([#274](https://github.com/databrickslabs/ontobricks/issues/274)).
- **Ontology & knowledge-graph modeling** ([#273](https://github.com/databrickslabs/ontobricks/issues/273)),
  **Virtual attributes in Business Rules / Conditions**
  ([#272](https://github.com/databrickslabs/ontobricks/issues/272), overlaps
  [#260](https://github.com/databrickslabs/ontobricks/issues/260)).
- **Collibra integration — metadata import** ([#275](https://github.com/databrickslabs/ontobricks/issues/275)).
- **Platform UX & localization** ([#278](https://github.com/databrickslabs/ontobricks/issues/278)) and
  **Industry standards evaluation** ([#279](https://github.com/databrickslabs/ontobricks/issues/279)).

Closed on this milestone: deferred workflow items from v0.6.0
([#269](https://github.com/databrickslabs/ontobricks/issues/269)), the Arrows.app
tracking entry ([#276](https://github.com/databrickslabs/ontobricks/issues/276), with
[#257](https://github.com/databrickslabs/ontobricks/issues/257) staying open on 0.11.0), and the
semantica inspiration note ([#280](https://github.com/databrickslabs/ontobricks/issues/280),
not planned).

---

## Backlog — requested, not scheduled

Requests with no milestone yet. They inform direction; none is committed.

- **Search entities by attribute value in Explorer** — follow-up from
  [#250](https://github.com/databrickslabs/ontobricks/issues/250): today search covers
  labels and IDs only. To be opened as its own enhancement.
- **Bulk catalog remapping for domain promotion across workspaces**
  ([#231](https://github.com/databrickslabs/ontobricks/issues/231)).
- **Mapping Diagnostics** that propose and explain repairs
  ([#213](https://github.com/databrickslabs/ontobricks/issues/213)) and jump to the
  errored concept in Studio ([#212](https://github.com/databrickslabs/ontobricks/issues/212)).
- **Mass-exclude unmapped entities** ([#143](https://github.com/databrickslabs/ontobricks/issues/143)).
- **rdfs labels instead of IRIs on the manual mapping page**
  ([#142](https://github.com/databrickslabs/ontobricks/issues/142), waiting for input).

---

## What changed since November

- **This edition is built from the GitHub Project** and its milestones, which now
  carry target dates; earlier editions used the Asana board.
- **0.9.4 is the shipping patch** (it replaces 0.9.3 as the current line).
- **0.10.0** gained entity import *Link to source* (#283) and closed its last
  board items; Ontology Evolve and UI i18n are open pull requests against it.
- **0.11.0 grew** with document ingestion (#281), Genie Pages write-back (#282),
  plain-language rule authoring (#251), and the term-reuse follow-ups
  (#285 – #287).
- **Marketplace deployment is the first 0.11.0 item in progress.**
- **Closed:** the deferred-workflow (#269) and Arrows.app tracking (#276)
  entries as completed, and the semantica inspiration note (#280) as not
  planned.

---

## How the pieces depend on each other

1. **0.10.0 Intelligence / Simulation → 0.11.0 Relationship Prediction** —
   Discovery jobs reuse the same job and Intelligence shell.
2. **Sanity Checks (0.10.0) → Autofix engine (0.11.0)** — advisory lints stay
   stable before one-click repair.
3. **Term reuse (#126 / #285 / #286 / #287)** — the picker, the multi-pair
   property model and the bundled vocabularies depend on each other and on how
   reused IRIs are locked against rename.
4. **Knowledge Store (0.9.0) → Document ingestion (#281)** — extraction reuses
   the parsed document corpus that Generate and Auto-Map already read.
5. **Genie read (0.10.0) → Genie write-back (#282) → Ontos (0.12.0)** — one asset
   and conflict model across platform ontology surfaces.
6. **Storage isolation design (0.11.0) → federation / Marketplace GA** — durable
   per-domain schemas before cross-workspace access.
7. **Incremental materialization → realtime** — realtime stays behind a working
   incremental / microbatch path.

---

## Open product questions

These decisions still shape the vision. They are not a backlog.

1. **Term reuse model** — several entries sharing one IRI, multi-valued domain
   and range, or empty domain/range on reused terms (#286).
2. **Incremental vs full rebuild defaults** — when the product picks
   incremental automatically, and how operators force a full rebuild.
3. **Predicted relationships write-back** — snapshot-only versus optional graph
   mutation with audit.
4. **LLM availability policy** — global allow-list, per-feature compatibility,
   and fallback behaviour (#254).
5. **Document extraction boundaries** — which facts may be written to the graph
   automatically and which need review (#281).
6. **UI language ownership** — which languages ship by default and who maintains
   the dictionaries (#196).
7. **Domain storage naming and migration** — fixed generated schema names versus
   operator selection for existing multi-domain installs.
8. **External write authentication** — scoped API keys versus a narrower
   Databricks-authenticated contract first.

---

## Share feedback

The most useful input is a concrete use case, not a feature request in the
abstract.

- **Attribute-value search** — which mapped attributes you search by, and the
  match modes you expect (contains, starts with, exact).
- **Term reuse and vocabularies** — which standard vocabularies you reuse and
  where the current model forces you to redefine terms.
- **Document ingestion** — document types, volume, and the review step you need
  before a fact enters the graph.
- **Incremental builds** — domain size, change rate, and acceptable staleness.
- **Enterprise governance** — API credentials, RBAC, audit retention, and
  cross-workspace requirements.

Describe the domain, expected outcome, security boundary, scale, and how you
would know it worked. That is what turns a vision item into a release.
