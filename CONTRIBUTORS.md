# Contributors

Thank you to everyone who has contributed to OntoBricks!

## Core Team

| Name | GitHub | Role |
|------|--------|------|
| Benoit Cayla | [@benoitcayladbx](https://github.com/benoitcayladbx) | Creator & Lead Maintainer |
| Dermot Smyth | [@dermotsmyth-db](https://github.com/dermotsmyth-db) | Contributor |
| Hugues Journeau | [@hourdays](https://github.com/hourdays) | Contributor |
| Eric Poilvet | [@epoilvet](https://github.com/epoilvet) | Contributor |
| Fiifi Botchway | [@FiifiB](https://github.com/FiifiB) | Contributor |
| Alex Picard | [@AlexPicard10](https://github.com/AlexPicard10) | Contributor |

## Community Contributors

| Name | GitHub | Contribution |
|------|--------|--------------|
| Sam Bryfczynski | [@sambryfczynski](https://github.com/sambryfczynski) | Databricks CLI profile auth for local development when PAT generation is blocked ([#49](https://github.com/databrickslabs/ontobricks/pull/49)) |
| Andreas Niehaus | [@a-niehaus](https://github.com/a-niehaus) | Fix for Claude serving endpoints returning list-style `message.content` ([#107](https://github.com/databrickslabs/ontobricks/issues/107), [#109](https://github.com/databrickslabs/ontobricks/pull/109)) |
| Brian Castelino | [@bcastelino](https://github.com/bcastelino) | Regression test for KG `/sync/filter` on non-DRAFT versions ([#110](https://github.com/databrickslabs/ontobricks/pull/110)) |
| lrubakhin | [@lrubakhin](https://github.com/lrubakhin) | Lakebase credential minting fix and improved bootstrap diagnostics ([#157](https://github.com/databrickslabs/ontobricks/pull/157)) |
| Ulrik Møller | [@ulsmo](https://github.com/ulsmo) | Contributor |
| Mitul | [@kmitul](https://github.com/kmitul) | Contributor |
| Ricky Cruz | [@rickynho-rccl](https://github.com/rickynho-rccl) | Diagnosis and patch for IF-THEN builtin atoms silently inferring zero triples ([#171](https://github.com/databrickslabs/ontobricks/issues/171), [#172](https://github.com/databrickslabs/ontobricks/pull/172); landed via [#222](https://github.com/databrickslabs/ontobricks/pull/222)) |
| LaurentPRAT-DB | [@LaurentPRAT-DB](https://github.com/LaurentPRAT-DB) | Per-connection MCP session isolation, folded `describe_entity` BFS traversal, `suggest_from_ontology` gap closure, and MCP client optimization guide ([#182](https://github.com/databrickslabs/ontobricks/pull/182), [#183](https://github.com/databrickslabs/ontobricks/pull/183), [#192](https://github.com/databrickslabs/ontobricks/pull/192), [#193](https://github.com/databrickslabs/ontobricks/pull/193)) |
| arunnayar-byte | [@arunnayar-byte](https://github.com/arunnayar-byte) | Viewer access to graph search and Graph Chat, entity-type filter fix in the explorer, and undefined-name fixes gated by F821 in CI ([#164](https://github.com/databrickslabs/ontobricks/pull/164), [#189](https://github.com/databrickslabs/ontobricks/pull/189), [#190](https://github.com/databrickslabs/ontobricks/pull/190)) |
| Amine Kerboute | [@CactusQuill](https://github.com/CactusQuill) | Paging of stage-3 completion output to fit the completion cap ([#206](https://github.com/databrickslabs/ontobricks/pull/206)); source-grounded ontology Generate attributes ([#363](https://github.com/databrickslabs/ontobricks/pull/363)); TaskManager cleanup fix ([#337](https://github.com/databrickslabs/ontobricks/pull/337)); Claude 5.x parameter fallback ([#384](https://github.com/databrickslabs/ontobricks/pull/384)); bulk **Exclude unmapped** in Mapping ([#383](https://github.com/databrickslabs/ontobricks/pull/383)) |
| Diego Antonelli | [@diego-antonelli](https://github.com/diego-antonelli) | Graph Chat `max_tokens` raised to 8192 and made configurable ([#223](https://github.com/databrickslabs/ontobricks/pull/223)); scheduled Lakehouse builds through the Delta builder ([#344](https://github.com/databrickslabs/ontobricks/pull/344)); opt-in enterprise deploy options ([#345](https://github.com/databrickslabs/ontobricks/pull/345)) |
| Simyung Yang | [@SimyungYang](https://github.com/SimyungYang) | Deploy-time app self-permissions, Explorer expand cap, Unity Catalog `DESCRIBE` columns, and Lakebase Autoscaling fixes (synced tables, bare branch, schema access) ([#312](https://github.com/databrickslabs/ontobricks/pull/312), [#314](https://github.com/databrickslabs/ontobricks/pull/314), [#315](https://github.com/databrickslabs/ontobricks/pull/315), [#316](https://github.com/databrickslabs/ontobricks/pull/316), [#324](https://github.com/databrickslabs/ontobricks/pull/324), [#325](https://github.com/databrickslabs/ontobricks/pull/325)) |
| Ashish Sinha | [@ashishsinha1602](https://github.com/ashishsinha1602) | Bounded and paged Stage-1 detection for wide tables, many tables and large documents in the OWL generator, with a built-in table grouper ([#173](https://github.com/databrickslabs/ontobricks/issues/173), [#355](https://github.com/databrickslabs/ontobricks/pull/355)); Explorer neighbours grouped by type with a per-type cap ([#369](https://github.com/databrickslabs/ontobricks/pull/369)) |
| Praneeth16 | [@Praneeth16](https://github.com/Praneeth16) | Ontology Evolve (now Evaluate): question coverage, proposed fixes, holdout validation and the experimental label ([#244](https://github.com/databrickslabs/ontobricks/pull/244), [#326](https://github.com/databrickslabs/ontobricks/pull/326), [#327](https://github.com/databrickslabs/ontobricks/pull/327), [#328](https://github.com/databrickslabs/ontobricks/pull/328)); on-behalf-of data-plane clients and `@trace_tool` span naming ([#241](https://github.com/databrickslabs/ontobricks/pull/241), [#242](https://github.com/databrickslabs/ontobricks/pull/242)) |
| antgei | [@antgei](https://github.com/antgei) | MCP `describe_entity` paging with matching entities first ([#358](https://github.com/databrickslabs/ontobricks/pull/358)) and GraphQL validation errors returned as-is ([#361](https://github.com/databrickslabs/ontobricks/pull/361)) |
| Suchismita Sahu | [@Suchi-BITS](https://github.com/Suchi-BITS) | Studio term picker to reuse existing classes and relationships by IRI ([#380](https://github.com/databrickslabs/ontobricks/pull/380)) and class-name matching in Find ([#382](https://github.com/databrickslabs/ontobricks/pull/382)) |
| Tatsat Pandey | [@tatsat3mutee](https://github.com/tatsat3mutee) | Labels in the Manual mapping tree ([#387](https://github.com/databrickslabs/ontobricks/pull/387)), class synonyms in Find ([#389](https://github.com/databrickslabs/ontobricks/pull/389)), and Windows-safe term picker tests ([#386](https://github.com/databrickslabs/ontobricks/pull/386)) |
| Ivan Wang | [@iwang-1](https://github.com/iwang-1) | Valid XSD datatypes in SHACL export and import ([#390](https://github.com/databrickslabs/ontobricks/pull/390)) |

## How to Contribute

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines on how to get involved.

---

*This list is maintained manually. If you've contributed and are not listed, please open a PR.*
