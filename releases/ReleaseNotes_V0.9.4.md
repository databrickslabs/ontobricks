# OntoBricks — Release Notes V0.9.4

**Release window:** November 2026<br>
**Type:** Patch release (v0.9.3 → v0.9.4)<br>
**Test status:** `uv run --frozen pytest -q -m "not scenario"`: 9779 passed, 337 skipped, 8 deselected.

This release is a patch on v0.9.3. It makes business-rule and OWL-axiom
reasoning actually reach the graph (axiom-driven transitivity and inverse
expansion, literal-object rule outputs, aggregate result classes), stops
Materialise from double-writing on Lakehouse, protects the app from the
cohort designer's full-graph previews, and makes Graph Chat respect its Depth
setting. No registry schema migration and no breaking MCP tool names.

---

## Highlights

- **OWL axioms drive scalable graph reasoning** — a self `owl:propertyChainAxiom`
  (`p ∘ p ⊑ p`) marks `p` transitive and runs the SQL transitive closure;
  `owl:inverseOf` expands to the missing reverse triples (provenance
  `graph:inverse`). The legacy property-characteristics panel (dead routes) is no
  longer the only source. ([#237](https://github.com/databrickslabs/ontobricks/issues/237))
- **Rule triples with literal objects are materialised** — SWRL, Decision Table
  and Aggregate outputs such as `greatWine "true"` were silently dropped by an
  all-URI filter; they now land in `…_inferred` and the graph.
  ([#236](https://github.com/databrickslabs/ontobricks/issues/236))
- **Aggregate rules materialise their result class** — a *Result entity* now
  types the matching group members. A rule without group-by / aggregate property
  cannot classify and is rejected at validation.
  ([#247](https://github.com/databrickslabs/ontobricks/pull/247))
- **No double write on Lakehouse** — ticking *Write to Delta* and *Append to graph
  database* when the Delta target is the graph's own `…_inferred` table now runs a
  single replace-write (manual Materialise, scheduled and API paths).
  ([#246](https://github.com/databrickslabs/ontobricks/pull/246))
- **Cohort designer bounded on large graphs** — live counters, *Trace path* and the
  sample-values picker no longer pull the whole graph above 100,000 triples, which
  was saturating the 2-vCPU app and returning 502 on every route.
  ([#248](https://github.com/databrickslabs/ontobricks/issues/248),
  [#249](https://github.com/databrickslabs/ontobricks/pull/249))
- **Graph Chat Depth is a hard limit** — `describe_entity` is capped by the Depth
  dropdown, entity types reached are listed with counts, and truncated results are
  flagged `TRUNCATED` instead of being presented as complete.
  ([#252](https://github.com/databrickslabs/ontobricks/issues/252))

---

## Reasoning

- `run_graph_reasoning` reads `ontology["axioms"]`: self property chains become
  transitive properties, `inverseOf` axioms drive `inverse_expand` (Delta and
  Lakebase via the shared `SQLGraphReasoningOps` mixin). The ontology editor now
  requires a result property for a `propertyChain` axiom.
- **Neo4j** does not support `owl:inverseOf` expansion yet: `inverse_expand` is a
  logged no-op (native Cypher is a follow-up).
- Only self chains (`p ∘ p ⊑ p`) are expanded; general `p ∘ q ⊑ r` chains remain a
  follow-up.
- Materialise filters keep literal objects (subject and predicate must still be
  URIs); adjacency traversal ignores literals at query time.

## Materialise (Lakehouse)

When the Delta target is the store's inferred companion, OntoBricks collapses the
two writes into one replace-write (`DeltaFlatStore.replace_inferred_companion`),
so repeated runs do not grow the table. A store failure no longer aborts the
Delta write. Materialising to the graph alone still appends across runs (Purge
first for a clean count).

## Cohorts

Above `PREVIEW_MAX_TRIPLES` (100,000, checked with a cached `COUNT`, 30 s) the
preview endpoints return `{too_large, triple_count, preview_cap}` without loading
the graph; the UI shows `—` with a tooltip, a message in the trace panel, and a
manual-entry hint in the sample-values picker. If the size check fails, the
preview falls back to the previous behaviour and logs a warning. Not covered yet:
*Preview cohorts*, *Why?* and *Materialise*; SQL pushdown and async builds remain
in #248.

## Graph Chat

The Depth dropdown caps the traversal depth the model can request, the system
prompt treats it as a hard limit, and results disclose the entity types reached
and any truncation. Regression dataset and judges were added under
`tests/eval/`; the live MLflow eval run is still to be done. Auto depth, a
post-answer completeness check and an aggregate counting tool are phases 2–3 of
#252.

## Housekeeping

- `CONTRIBUTORS.md` and `licenses/` refreshed (neo4j, psycopg, DOMPurify added;
  `owlrl` license corrected to W3C-20150513).
- Release-notes routine now also covers contributors and licenses.

---

## Documentation

`docs/user-guide.md` (axiom reasoning, rule materialisation, Lakehouse single
write, Graph Chat Depth), `docs/advanced_features.md` (cohort preview limits),
`docs/architecture.md` and `docs/backend.md` (`inverse_expand`, axiom-driven
reasoning), `README.md`, `docs/README.md`.

---

## Upgrade notes

- No configuration change and no registry schema migration.
- Re-run Inference / Materialise to pick up literal-object and aggregate
  result-class triples; domains with both Lakehouse write options ticked can
  clean duplicates with **Purge Inferences** first.
- Aggregate rules that set a *Result entity* without a group-by or aggregate
  property must be edited (validation now rejects them).
- On very large graphs the Cohort live counters show `—`; use *Save rule* and
  *Materialise*, or narrow the rule.
- Neo4j-backed domains do not get inverse expansion yet.
