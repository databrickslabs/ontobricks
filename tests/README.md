# OntoBricks Test Suite

This directory contains **818 test files** covering unit tests, agent evaluations, contract tests, property-based tests, MCP integration tests, Playwright UI/API E2E flows, and live Databricks scenario campaigns.

## Running Tests

```bash
# Standard suite (excludes opt-in live scenarios)
uv run --frozen pytest -q -m "not scenario"

# Full live E2E scenario campaign (requires running app + Databricks warehouse)
make scenario-campaign

# Single live scenario
ONTOBRICKS_SCENARIO_LIVE=1 uv run --frozen pytest \
  tests/e2e/scenarios/test_scenario_06_virtual_entities.py -m scenario -v -s --no-cov
```

## Live E2E Scenarios (`tests/e2e/scenarios/`)

The scenario suite is an ordered, opt-in (`-m scenario`, `ONTOBRICKS_SCENARIO_LIVE=1`) end-to-end campaign against a running OntoBricks instance and a real Databricks SQL warehouse. See `tests/e2e/scenarios/README.md` for environment variables, chaining, and isolation details.

| File | Description |
| --- | --- |
| `test_full_lifecycle.py` | **Deterministic full-lifecycle smoke** — session-only end-to-end journey through ontology creation, mapping, and explorer flows without mutating the registry. |
| `test_scenario_00_purge.py` | **Preflight purge** — deletes leftover `Zz*` / `ZZ_*` campaign domains (and legacy test folders) so the scenario campaign starts from a clean registry. |
| `test_scenario_01_generate_live.py` | **Live generation & KG build (V1)** — imports Unity Catalog metadata, runs AI ontology generation and automapping, builds the Knowledge Graph, and persists `ZzTestScenario1` as V1. |
| `test_scenario_02_collab_lifecycle.py` | **Collaboration & versioning lifecycle (V1 -> DRAFT V2)** — exercises comments, tasks, and review workflow on V1, then branches a DRAFT V2. |
| `test_scenario_03_rules_analysis.py` | **Rules, reasoning & analysis (V2)** — adds SHACL constraints and IF-THEN business rules, runs reasoning and graph analysis on V2, and builds V2's graph while leaving V1 untouched. |
| `test_scenario_04_metadata_integrity.py` | **Metadata refresh & integrity** — self-contained domain over scratch UC tables verifying metadata discovery, schema-drift detection, and integrity checks. |
| `test_scenario_05_zero_copy_entity_features.py` | **Lakehouse zero-copy entity features** — builds `ZzTestZeroCopy` with `VIEW`-backed zero-copy tables, proves live UC inserts appear without rebuild, and exercises virtual attributes (UC table function), a UC function action, and an IF-THEN business rule. |
| `test_scenario_06_virtual_entities.py` | **Virtual entities & cross-context rules** — prepares `ZzTestVirtualSource` (4 entities: `Customer`, `Account`, `Product`, `Region`; 3 relationships), links all 4 as virtual entities into `ZzTestVirtualConsumer`, extends it with 3 local entities and 6 relationships (4 cross-context + 2 local), verifies inherited attributes and read-only guards, and runs IF-THEN reasoning + materialization. |
| `test_scenario_07_business_rules_publish.py` | **Business rules: prepare, then publish parity** — builds `ZzTestBusinessRules` with 5 Simple (IF-THEN) and 5 Complex (SPARQL CONSTRUCT) rules created through the UI, runs and materialises them, publishes V1, and asserts that the triple counts (initial, after Preparation, after Publishing) match exactly. Writes `artifacts/scenarios/scenario_07_business_rules_report.md`. |
| `test_scenario_validation.py` | **Campaign validation & report** — read-only final step asserting the cumulative state produced by prior scenarios and emitting `campaign_report.md`. |

## Directory Summary

| Directory | Test Files |
| --- | ---: |
| `agents/agent_mapping_pge` | 8 |
| `agents/agent_supervisor` | 2 |
| `back/core/databricks` | 2 |
| `back/core/digitaltwin` | 3 |
| `back/core/errors` | 1 |
| `back/core/helpers` | 1 |
| `back/core/logging` | 1 |
| `back/core/w3c/shacl` | 4 |
| `back/core/w3c/sparql` | 3 |
| `contract` | 2 |
| `e2e/api` | 1 |
| `e2e/domain` | 3 |
| `e2e/dtwin` | 2 |
| `e2e/help` | 1 |
| `e2e/home` | 1 |
| `e2e/mapping` | 2 |
| `e2e/navigation` | 3 |
| `e2e/ontology` | 8 |
| `e2e/registry` | 1 |
| `e2e/scenarios` | 10 |
| `e2e/security` | 2 |
| `e2e/settings` | 2 |
| `eval` | 6 |
| `live_integration` | 2 |
| `mcp` | 2 |
| `mcp/integration` | 5 |
| `property` | 3 |
| `units` | 2 |
| `units/agents` | 37 |
| `units/api` | 67 |
| `units/architecture` | 6 |
| `units/auth` | 7 |
| `units/config` | 1 |
| `units/core` | 63 |
| `units/domain` | 20 |
| `units/dtwin` | 42 |
| `units/e2e` | 1 |
| `units/examples` | 3 |
| `units/front` | 215 |
| `units/graphdb` | 35 |
| `units/graphdb/delta` | 12 |
| `units/graphdb/serve` | 3 |
| `units/jobs` | 1 |
| `units/mapping` | 16 |
| `units/mcp` | 13 |
| `units/objects` | 1 |
| `units/ontology` | 49 |
| `units/ontology/evolution` | 8 |
| `units/pge_eval` | 2 |
| `units/reasoning` | 14 |
| `units/registry` | 50 |
| `units/scripts` | 16 |
| `units/session` | 1 |
| `units/settings` | 41 |
| `units/shared` | 1 |
| `units/simulation` | 6 |
| `units/ui` | 4 |

## Complete Test Inventory

### `agents/agent_mapping_pge` (8)

- `test_contracts.py` — Smoke tests for the PGE contracts.
- `test_coverage.py` — Tests for deterministic coverage enforcement + derived mappings.
- `test_critic.py` — Tests for the mapping-PGE Semantic Critic agent (Sprint 6).
- `test_deterministic_evaluator.py` — Tests for the deterministic (stage-1) evaluator of the mapping PGE pipeline.
- `test_engine.py` — Tests for the mapping-PGE orchestrator (Sprint 7).
- `test_entity_generator.py` — Tests for the mapping-PGE EntityGenerator agent (Sprint 4).
- `test_planner.py` — Tests for the mapping-PGE Planner agent (Sprint 3).
- `test_relationship_generator.py` — Tests for the mapping-PGE RelationshipGenerator agent (Sprint 5).

### `agents/agent_supervisor` (2)

- `test_complexity.py` — Unit tests for the deterministic complexity assessor + baseline routing.
- `test_engine.py` — Unit tests for the supervisor engine selection + dispatch.

### `back/core/databricks` (2)

- `test_request_identity.py` — Tests for request identity (2 test cases).
- `test_sqlwarehouse_pool_identity.py` — Tests for sqlwarehouse pool identity (4 test cases).

### `back/core/digitaltwin` (3)

- `test_cohort_service_units.py` — Direct unit tests for CohortService pure-function surface.
- `test_digitaltwin_units.py` — Direct unit tests for DigitalTwin pure-function surface (T-M1.P3 sample under CNS).
- `test_sparql_obo.py` — Tests for sparql obo (1 test case).

### `back/core/errors` (1)

- `test_errors.py` — Unit tests for back.core.errors hierarchy (T-M1.P5 under CNS).

### `back/core/helpers` (1)

- `test_data_plane_client.py` — Unit tests for data plane client (_FakeClient).

### `back/core/logging` (1)

- `test_log_manager.py` — Unit tests for back.core.logging.LogManager (T-M1.P4 under CNS).

### `back/core/w3c/shacl` (4)

- `test_shacl_generator.py` — Unit tests for SHACLGenerator (T-M1.P1 sample under CNS).
- `test_shacl_parser.py` — Unit tests for SHACLParser (T-M1.P1 sample under CNS).
- `test_shacl_report_parsing.py` — An unparseable PySHACL report must fail loudly, never read as 'conforms'.
- `test_shacl_service.py` — Unit tests for SHACLService (T-M1.P1 sample under CNS).

### `back/core/w3c/sparql` (3)

- `test_query_safety.py` — Read-only SPARQL safety boundary.
- `test_sparql_capability_validator.py` — Unit tests for Spark SPARQL capability validation.
- `test_sparql_translator_units.py` — Direct unit tests for SparqlTranslator.translate_sparql_to_spark (T-M1.P2 sample under CNS).

### `contract` (2)

- `test_graphql_schema.py` — GraphQL schema contract tests (T-M2.P5 under CNS).
- `test_openapi_contract.py` — OpenAPI contract tests for OntoBricks REST APIs (T-M2.P4 under CNS).

### `e2e/api` (1)

- `test_external_api_flows.py` — E2E — External API v1 (/api/v1/…).

### `e2e/domain` (3)

- `test_domain_api_flows.py` — E2E — Domain internal API (/domain/…).
- `test_domain_flows.py` — E2E — Domain page sidebar navigation.
- `test_domain_versions_cards.py` — Mocked browser contracts for Domain version cards and actions.

### `e2e/dtwin` (2)

- `test_dtwin_api_flows.py` — E2E — Knowledge Graph internal API (/dtwin/…).
- `test_dtwin_flows.py` — E2E — Knowledge Graph page.

### `e2e/help` (1)

- `test_help_modal_flows.py` — Layer 2 UI Tests -- Help Center modal (Playwright).

### `e2e/home` (1)

- `test_home_api_flows.py` — E2E — Home / session / validation JSON API.

### `e2e/mapping` (2)

- `test_mapping_api_flows.py` — E2E — Mapping internal API (/mapping/…).
- `test_mapping_flows.py` — E2E — Graph → Management → Prepare (Mapping merged into Prepare).

### `e2e/navigation` (3)

- `test_navigation_flows.py` — E2E — Navigation, Home page, About page.
- `test_resolve_flows.py` — Layer 2 UI Tests -- Entity URI resolution endpoints (Playwright).
- `test_sidebar_bottom_alignment.py` — Rendered contracts for desktop alignment and mobile natural flow.

### `e2e/ontology` (8)

- `test_axiom_flows.py` — E2E — Ontology Axiom API (/ontology/axioms/…).
- `test_class_crud_flows.py` — E2E — Ontology › Class CRUD.
- `test_import_flows.py` — E2E — Ontology › Import.
- `test_information_flows.py` — E2E — Ontology › Information section.
- `test_owl_export_flows.py` — E2E — Ontology › OWL Export & Generation.
- `test_property_crud_flows.py` — E2E — Ontology › Property (Relationship) CRUD.
- `test_sidebar_flows.py` — E2E — Ontology page sidebar navigation.
- `test_studio_multi_select_flows.py` — E2E — Ontology Studio › multi-select regressions (real browser pointer input).

### `e2e/registry` (1)

- `test_registry_flows.py` — Layer 2 UI Tests -- Registry on the Home page (Playwright).

### `e2e/scenarios` (10)

- `test_full_lifecycle.py` — **Deterministic full-lifecycle smoke** — session-only end-to-end journey through ontology creation, mapping, and explorer flows without mutating the registry.
- `test_scenario_00_purge.py` — **Preflight purge** — deletes leftover `Zz*` / `ZZ_*` campaign domains (and legacy test folders) so the scenario campaign starts from a clean registry.
- `test_scenario_01_generate_live.py` — **Live generation & KG build (V1)** — imports Unity Catalog metadata, runs AI ontology generation and automapping, builds the Knowledge Graph, and persists `ZzTestScenario1` as V1.
- `test_scenario_02_collab_lifecycle.py` — **Collaboration & versioning lifecycle (V1 -> DRAFT V2)** — exercises comments, tasks, and review workflow on V1, then branches a DRAFT V2.
- `test_scenario_03_rules_analysis.py` — **Rules, reasoning & analysis (V2)** — adds SHACL constraints and IF-THEN business rules, runs reasoning and graph analysis on V2, and builds V2's graph while leaving V1 untouched.
- `test_scenario_04_metadata_integrity.py` — **Metadata refresh & integrity** — self-contained domain over scratch UC tables verifying metadata discovery, schema-drift detection, and integrity checks.
- `test_scenario_05_zero_copy_entity_features.py` — **Lakehouse zero-copy entity features** — builds `ZzTestZeroCopy` with `VIEW`-backed zero-copy tables, proves live UC inserts appear without rebuild, and exercises virtual attributes (UC table function), a UC function action, and an IF-THEN business rule.
- `test_scenario_06_virtual_entities.py` — **Virtual entities & cross-context rules** — prepares `ZzTestVirtualSource` (4 entities: `Customer`, `Account`, `Product`, `Region`; 3 relationships), links all 4 as virtual entities into `ZzTestVirtualConsumer`, extends it with 3 local entities and 6 relationships (4 cross-context + 2 local), verifies inherited attributes and read-only guards, and runs IF-THEN reasoning + materialization.
- `test_scenario_07_business_rules_publish.py` — **Business rules: prepare, then publish parity** — 5 Simple + 5 Complex rules created in the UI; Initial -> Preparation -> Published triple counts must match exactly (28 inferred triples: Simple 3/1/3/3/2, Complex 4/3/3/3/3).
- `test_scenario_validation.py` — **Campaign validation & report** — read-only final step asserting the cumulative state produced by prior scenarios and emitting `campaign_report.md`.

### `e2e/security` (2)

- `test_access_denied_flows.py` — Layer 2 UI Tests -- `/access-denied` page (Playwright).
- `test_permissions_flows.py` — Layer 2 UI Tests -- CSRF + permission enforcement (Playwright).

### `e2e/settings` (2)

- `test_settings_flows.py` — E2E — Settings page UI.
- `test_write_flows.py` — Layer 2 UI Tests -- write-flow smoke tests (Playwright).

### `eval` (6)

- `test_large_schema_stress.py` — Offline tests for the #173 large-schema stress harness.
- `test_run_agent_complex_rule_builder.py` — Offline tests for the agent_complex_rule_builder eval harness.
- `test_run_agent_dtwin_chat_depth.py` — Judge contracts for the Depth-setting checks in `run_agent_dtwin_chat.py`.
- `test_run_agent_owl_generator.py` — Focused tests for `tests/eval/run_agent_owl_generator.py`'s `--live` wiring (final-review closure item 1).
- `test_staged_contract.py` — Focused tests for the staged-contract eval harness.
- `test_staged_dataset_metadata_shape.py` — Dataset-fixture contract: staged rows' `input.metadata.tables` must use the same shape production metadata tools consume.

### `live_integration` (2)

- `test_app_smoke.py` — Smoke probes against the deployed OntoBricks FastAPI app.
- `test_mcp_smoke.py` — Smoke probes against the deployed mcp-ontobricks FastMCP server.

### `mcp` (2)

- `test_tool_http_boundary.py` — Every MCP tool and resource crosses the shared `http_client` boundary.
- `test_user_header_forwarding.py` — End-user identity forwarding from the MCP server to the OntoBricks API.

### `mcp/integration` (5)

- `test_dataset_context_tools.py` — Behavioral integration tests for external dataset context in MCP tools.
- `test_more_smoke_tools.py` — More MCP tool happy-paths (T-M3 expansion under CNS).
- `test_smoke_tools.py` — MCP tool happy-path smoke tests (T-M3 under CNS).
- `test_tool_parametrized.py` — Parametrized MCP tool tests (T-M3 / M2.P6 expansion).
- `test_tool_schemas.py` — MCP tool schema tests (T-M3 under CNS).

### `property` (3)

- `test_owl_roundtrip.py` — Property-based roundtrip tests for OWL parser ↔ generator (T-M6 under CNS).
- `test_r2rml_idempotent.py` — Property-based tests for R2RML generator/parser (T-M6 expansion under CNS).
- `test_shacl_conformance.py` — Property-based tests for SHACL parser/generator (T-M6 expansion under CNS).

### `units` (2)

- `test_e2e_collection_gating.py` — Unit tests for e2e/scenario collection gating (Playwright isolation).
- `test_user_agent.py` — Verify that every outbound HTTP call site sets User-Agent: OntoBricks/<version>.

### `units/agents` (37)

- `test_agent_business_rules_generator.py` — Engine-level tests for `agents.agent_business_rules_generator.engine`.
- `test_agent_cohort_engine.py` — Engine-level tests for `agents.agent_cohort.engine` (Stage 2).
- `test_agent_cohort_tools.py` — Unit tests for `agents.agent_cohort.tools` (Stage 2 — NL → CohortRule).
- `test_agent_complex_rule_builder.py` — Engine + tool tests for `agents.agent_complex_rule_builder`.
- `test_agent_design_fixer_engine.py` — Unit tests for agent_design_fixer engine.
- `test_agent_design_fixer_tools.py` — Unit tests for agent_design_fixer read-only tools.
- `test_agent_dtwin_chat.py` — Unit tests for `agents.agent_dtwin_chat.tools`.
- `test_agent_dtwin_chat_engine.py` — Unit tests for Graph Chat final-answer normalization.
- `test_agent_engine_base.py` — Tests for agents.engine_base – shared agent infrastructure.
- `test_agent_ontology_assistant_engine.py` — Unit tests for `agents.agent_ontology_assistant.engine` and `tools`.
- `test_agent_owl_generator_class_cap.py` — Over-generation (class-cap) guard tests for `agents.agent_owl_generator.engine`.
- `test_agent_owl_generator_truncation.py` — Truncation-guard tests for `agents.agent_owl_generator.engine`.
- `test_agent_serialization.py` — Tests for agents.serialization – agent step serialization.
- `test_agent_simulation_facts.py` — Engine and tool tests for agent_simulation_facts (scripted LLM).
- `test_agent_tracing.py` — Tests for agents.tracing – MLflow tracing helpers.
- `test_auto_assign_virtual_entities.py` — Auto-Map maps relationships to a virtual (reference) entity from the local FK.
- `test_auto_assignment_metric_views.py` — Auto-Map must treat Unity Catalog metric views as metric-aware sources.
- `test_collapsed_uc_fqn.py` — Regression for GH #214 — collapsed Unity Catalog FQNs in mapping SQL.
- `test_contracts_object_kind.py` — TableRole carries object_kind through the planner slice.
- `test_deterministic_metric_sql.py` — Static metric-view SQL guard in the deterministic evaluator.
- `test_documents_tool.py` — Agent document tools read only the Lakebase Knowledge Store corpus.
- `test_generator_prompt_metric.py` — Both PGE generators instruct metric-aware SQL for metric-view sources.
- `test_graph_formatting_context.py` — Tests for graph formatting context (6 test cases).
- `test_llm_secret_hygiene.py` — Credentials stay out of MLflow traces; LLM errors reach users without URL or body.
- `test_llm_utils.py` — Tests for LLM utility functions.
- `test_loopback_http.py` — Unit tests for `agents.tools.loopback_http` header forwarding.
- `test_mapping_tools.py` — Regression tests for agents/tools/mapping.py's SQL deduplication guard.
- `test_metadata_outline_tools.py` — Bounded metadata tools for Stage-1 detection (issue #173).
- `test_metric_view_eval_contract.py` — Judge validation for the metric-view SQL-generation eval contract.
- `test_owl_generator_detection_at_scale.py` — Stage-1 detection at scale (issue #173, part b).
- `test_owl_generator_metric_views.py` — Generate Stage 1 must see UC metric views as first-class sources.
- `test_owl_generator_schemas.py` — Structured-schema parsing/validation for the staged owl-generator.
- `test_owl_generator_staged.py` — Staged orchestrator contracts for `agents.agent_owl_generator.staged`.
- `test_relation_deduplicator.py` — Semantic deduplication of Stage-3 Generate relations.
- `test_simulation_insights_engine.py` — Engine behaviour for `agent_simulation_insights` (LLM mocked).
- `test_simulation_insights_tools.py` — Dual-graph read-only tools for `agent_simulation_insights`.
- `test_table_grouper.py` — Table grouping for Stage-1 detection at scale (issue #173).

### `units/api` (67)

- `test_admin_only_domain_create.py` — Create Domain persistence is restricted to app administrators.
- `test_align_iris_endpoint.py` — Studio action: POST /ontology/align-iris re-homes IRIs under the Base URI.
- `test_api_service.py` — Tests for api.service — external REST API business logic.
- `test_assistant_invoke_credentials.py` — POST /ontology/assistant/invoke must not forward caller credentials in Apps mode.
- `test_build_objects_endpoint.py` — GET /dtwin/build/objects: read-only for all, `can_drop` + drop routes admin-only.
- `test_build_page_spinners.py` — Contract tests for Build-page (Lakebase) inline retrieval spinners.
- `test_comment_endpoints.py` — Tests for the internal /comments router request plumbing.
- `test_complex_rule_assistant_chat.py` — Payload tests for `POST /ontology/business-rules/complex-assistant/chat`.
- `test_delete_version_endpoints.py` — Tests for delete version endpoints (5 test cases).
- `test_design_autofix_endpoints.py` — Unit coverage for design-checks Auto-fix propose/apply routes.
- `test_discussion_panel_assets.py` — Contract tests for the Discussion panel front-end assets.
- `test_document_routes.py` — Route contracts for the Knowledge Store document endpoints (Lakebase).
- `test_domain_classes_endpoint.py` — Tests for GET /api/v1/domain/classes.
- `test_domain_current_user_endpoint.py` — Tests for the `GET /domain/current-user` endpoint.
- `test_dq_rule_list.py` — Every rule a run executes is offered for selection, under its check id.
- `test_dq_run_selection.py` — A data quality run only covers the dimensions the user selected.
- `test_dtwin_adjacency_refresh.py` — Contracts for `POST /dtwin/adjacency/refresh`.
- `test_dtwin_analytics.py` — Tests for the analytics preflight check and compute endpoint.
- `test_dtwin_assistant_chat.py` — Response payload tests for Graph Chat assistant routes.
- `test_dtwin_chat_pending_action_cache.py` — Regression test: a pending Action token minted mid-turn must survive.
- `test_dtwin_chat_persist_flag.py` — `persist` flag on `POST /dtwin/assistant/chat`.
- `test_dtwin_clusters.py` — Clusters routes: detection and materialization are background tasks, reads are bounded, and the preflight reason reaches the client.
- `test_dtwin_insights_stream.py` — `POST /dtwin/assistant/insights/stream` — the Evaluate business-insights route.
- `test_dtwin_metric_series.py` — Task 2 contract tests for graph-metric paginated series.
- `test_dtwin_nodes_action_confirm.py` — Tests for the session-aware Action confirmation flow.
- `test_dtwin_nodes_business_rule.py` — Routes for triggering an entity business rule (IF-THEN) from the Explorer and MCP.
- `test_dtwin_nodes_context.py` — Tests for session-aware Graph Chat node-context routes.
- `test_dtwin_patterns.py` — Pattern routes: detection/materialize are background tasks; reads are bounded.
- `test_dtwin_sparql_routes.py` — SPARQL route safety is enforced before session or warehouse access.
- `test_edit_lock_endpoints.py` — Tests for the internal /domain/edit-lock router request plumbing.
- `test_entity_import_routes.py` — Route wiring for Studio Import entity (handlers called directly).
- `test_explorer_access.py` — Tests for explorer access (4 test cases).
- `test_external_api.py` — Tests for external API endpoints (/api/v1/*).
- `test_generate_routes.py` — Route contracts for the staged ontology Generate workflow (plan task 4 of `staged-ontology-generate`).
- `test_graph_access_gate.py` — Tests for graph access gate (15 test cases).
- `test_graphql.py` — Tests for back.core.graphql — schema builder and resolvers.
- `test_help_api.py` — Tests for the in-app Help Center JSON/binary API.
- `test_if_then_retraction_routes.py` — HTTP contract of the Simple-rule retraction (`action: "retract"`).
- `test_inherited_bridges_endpoint.py` — GET /ontology/bridges/inherited: bridges reference classes inherit from their source.
- `test_integrity_endpoints.py` — Route contracts for the Pillar 1 integrity endpoints.
- `test_knowledge_pages_route.py` — Route tests for `GET /domain/pages/list` (Context → Genie Pages).
- `test_llm_endpoints.py` — Tests for the combined Gateway and legacy LLM target catalog.
- `test_mapping_obo.py` — Tests for mapping obo (2 test cases).
- `test_mapping_reference_snapshots.py` — Diagnostics: stale snapshots of virtual entities are loaded once per source context.
- `test_mapping_uc_discovery_errors.py` — Mapping table/column discovery surfaces UC failures as 502, not as empty.
- `test_mcp_dataplane_failclosed.py` — Data-plane routes fail-closed when no end-user identity is forwarded.
- `test_mcp_domain_policy.py` — Per-domain MCP policy enforcement on the external API surfaces.
- `test_no_llm_route_contract.py` — Source-order contract for domain-level LLM route guards.
- `test_node_action_endpoint.py` — Tests for POST /api/v1/digitaltwin/nodes/action.
- `test_node_context_endpoint.py` — Tests for GET /api/v1/digitaltwin/nodes/context.
- `test_node_job_action.py` — POST /api/v1/digitaltwin/nodes/action for kind=job.
- `test_node_shacl_endpoint.py` — Entity SHACL facet endpoints and the shape counts that gate them.
- `test_ontology_generate_route.py` — Unit coverage for ontology OWL generation routes.
- `test_removal_preview.py` — POST /ontology/rules/sparql_rules/removal-preview: count before a removal runs.
- `test_review_endpoints.py` — Tests for the internal /review router request plumbing.
- `test_route_authorization_hardening.py` — Task routes are owner-scoped; mutating routes carry explicit role guards.
- `test_routes.py` — Tests for FastAPI routes.
- `test_rules_package_routes.py` — Routes for the rules package: GET /ontology/rules/export, POST /ontology/rules/import.
- `test_rules_virtual_routes.py` — Routes accept attribute reads on a virtual entity and refuse writes to it.
- `test_serve_plan_endpoint.py` — GET /dtwin/serve/plan: thin wrapper around ServePlan for the current domain.
- `test_set_version_status_endpoint.py` — Tests for the POST /domain/set-version-status internal endpoint.
- `test_ui_branding_settings.py` — API tests for Settings → UI Branding endpoints.
- `test_ui_rendering.py` — Layer 1 UI Tests -- HTML Rendering Verification.
- `test_v1_credentials.py` — Public /api/v1 must not use caller-supplied Databricks credentials in Apps mode.
- `test_virtual_attributes_endpoint.py` — Virtual attributes on the node-context and Compute endpoints.
- `test_virtual_entity_attributes_endpoint.py` — Explorer "Retrieve attributes" endpoint for virtual (reference) entities.
- `test_virtual_entity_source_view_endpoint.py` — Studio read-only view of a virtual entity: GET /ontology/entity-import/source-entity.

### `units/architecture` (6)

- `test_backend_import_boundary.py` — Backend cloisonnement guardrail (design spec §6 / §8).
- `test_class_per_file.py` — One public class per file, named after the class (`.coding_rules §2-3`).
- `test_no_duplicate_definitions.py` — No function or method is silently redefined in the same scope (ruff F811).
- `test_package_reexports.py` — Every public class in `back/objects/<subpackage>/` is re-exported (`.coding_rules §7`).
- `test_size_budget.py` — Size budget: classes <= 800 LOC, functions/methods <= 100 LOC.
- `test_w3c_import_cycle.py` — Regression: back.core.w3c must import without cycling through back.objects.

### `units/auth` (7)

- `test_auth.py` — Tests for Databricks auth utilities and DatabricksAuth.
- `test_csrf_middleware.py` — Tests for shared.fastapi.csrf – CSRF middleware (double-submit cookie).
- `test_lakebase_auth.py` — Unit tests for `back.core.databricks.lakebase.LakebaseAuth`.
- `test_lakebase_auth_project_resolution.py` — Project resolution order for :class:`LakebaseAuth`.
- `test_permission_middleware.py` — Tests for PermissionMiddleware (shared.fastapi.main).
- `test_permissions.py` — Tests for back.objects.registry.PermissionService — permission service.
- `test_route_guards.py` — Tests for api.routers.internal._guards.require — the declarative permission FastAPI dependency.

### `units/config` (1)

- `test_no_registry_volume.py` — Guardrails: the registry UC Volume was removed in v0.9.0.

### `units/core` (63)

- `test_acting_identity.py` — MCP acting-identity swap: only the MCP SP may forward an end user.
- `test_community_job_sql.py` — Label propagation in the Lakeflow job, run against SQLite.
- `test_community_materializer.py` — CommunityMaterializer: set-based writes, bounded reads, both store kinds.
- `test_community_vocabulary.py` — URI helpers for community materialisation.
- `test_companion_ddl_pgcrypto.py` — Unit tests for Lakebase companion DDL pgcrypto handling.
- `test_companion_ddl_schema_access.py` — Unit tests for the graph-schema access check in the Lakebase companion DDL.
- `test_dashboard_service.py` — Tests for back.core.databricks.DashboardService.
- `test_databricks_auth_on_behalf_of.py` — An explicit on-behalf-of token wins over the app service principal (Apps mode).
- `test_databricks_client.py` — Tests for Databricks client.
- `test_document_extractor.py` — Unit tests for `back.core.databricks.document.DocumentExtractor`.
- `test_document_extractor_bytes.py` — Volume-free parsing: DocumentExtractor.extract_from_bytes (inline base64).
- `test_document_parse_service.py` — DocumentParseService backed by the Lakebase document store (no UC Volume).
- `test_domain_llm_guard.py` — Tests for domain llm guard (5 test cases).
- `test_errors.py` — Tests for the centralized error handling module (back.core.errors).
- `test_graph_analysis_sql_escaping.py` — Spark SQL literals built from user input double backslashes before quotes.
- `test_graph_analytics_job_exit.py` — A successful analytics run must not leave the CLI via `SystemExit`.
- `test_graph_analytics_job_sql.py` — Verify the Lakeflow job's graph algorithms against a NetworkX oracle.
- `test_graph_query_bounds.py` — Regression tests for the Graph Chat event-loop-hang fix.
- `test_graphdb_factory.py` — Tests for GraphDBFactory, GraphBackend, and graph DB capability flags.
- `test_health.py` — Unit tests for the readiness probes in `shared.fastapi.health`.
- `test_helpers.py` — Tests for back.core.helpers — Databricks client/credentials helpers.
- `test_job_action_runner.py` — JobActionRunner list / run_now / wait_for against a fake WorkspaceClient.
- `test_job_communities.py` — JobCommunities: run wiring and bounded read-back of the job's tables.
- `test_job_metrics.py` — Tests for the job-backed analytics mode: source resolution and read-back.
- `test_job_patterns.py` — JobPatterns: run wiring and bounded read-back of the job's tables.
- `test_knowledge_pages.py` — Tests for Knowledge Pages normalize helper and KnowledgePageService.
- `test_lakebase_flat_store.py` — Unit tests for FlatStore (mocked DB cursor).
- `test_lakebase_project_service.py` — Unit tests for paginated Lakebase project discovery.
- `test_lakeflow_runner.py` — Tests for triggering and following the graph-analytics job run.
- `test_mcp_graphless_policy.py` — Contracts for the ontology-only MCP policy (No Backend domains).
- `test_mcp_tools_policy.py` — Per-domain MCP policy catalog and coercion contracts.
- `test_metadata_mgt.py` — Tests for back.core.databricks.uc.MetadataService — metadata management.
- `test_metadata_service_object_kind.py` — MetadataService tags object_kind and metric-view column roles on load.
- `test_metadata_service_uc_failures.py` — UC listing / DESCRIBE failures must not be reported as empty schemas.
- `test_metric_sql.py` — Tests for the metric-aware base-SQL builder.
- `test_middleware_session.py` — Tests for back.objects.session.FileSessionMiddleware — file-based session middleware.
- `test_model_service_catalog.py` — Tests for executable Unity AI Gateway model-service discovery.
- `test_pattern_diagram.py` — pattern_diagram: shape-edge rows + shape tokens -> layered diagram model.
- `test_pattern_job_preflight.py` — Pattern discovery is job-only, so every blocked state must name its remedy.
- `test_pattern_job_sql.py` — Egocentric pattern signatures in the Lakeflow job, run against SQLite.
- `test_profiles.py` — Tests for the entity-type labelling heuristics.
- `test_query_limits.py` — Unit tests for graph read-query bounds (:mod:`back.core.query_limits`).
- `test_run_blocking_context.py` — `run_blocking` must keep request-scoped ContextVars in the worker thread.
- `test_saved_pattern_store.py` — SavedPatternStore: Detect catalog snapshots in a Delta table, never in the graph.
- `test_sparql_jsonld.py` — SPARQL CONSTRUCT/DESCRIBE JSON-LD output format.
- `test_sql_literal_escaping.py` — SQL string literals built by the SQL-emitting engines stay closed.
- `test_sql_warehouse.py` — Tests for SQLWarehouse (Databricks SQL Warehouse helper).
- `test_sql_wizard.py` — Tests for SQL Wizard Service - Text-to-SQL Generation.
- `test_startup_fallback.py` — The fallback app served when startup fails must not leak the error.
- `test_statement_execution_warehouse.py` — Tests for Databricks Apps INLINE Statement Execution reads.
- `test_sync_uc_schema.py` — Tests for Unity Catalog schema DDL before synced-table registration.
- `test_synced_table_manager.py` — Unit tests for :class:`SyncedTableManager`.
- `test_synced_tables_rest_api.py` — Unit tests for the synced-table REST clients behind :class:`SyncedTableManager`.
- `test_task_manager.py` — Tests for back.core.task_manager — async task tracking.
- `test_timing_middleware.py` — Tests for shared.fastapi.timing – RequestTimingMiddleware.
- `test_try_cast_policy.py` — Guard: the Spark SQL emitters this project controls must never emit a bare `CAST(`.
- `test_uc_file_service.py` — Tests for back.core.databricks.uc_file_service — UC volume file operations.
- `test_ui_branding_middleware.py` — Unit tests for HTML-gated UI branding middleware.
- `test_unity_catalog.py` — Tests for UnityCatalog (Databricks Unity Catalog metadata).
- `test_unity_catalog_object_kind.py` — Tests for UC object-kind mapping and metric-view column classification.
- `test_uri_sql_helpers.py` — Tests for back.core.helpers.URIHelpers and SQLHelpers.
- `test_volume_file_service.py` — Tests for back.core.databricks.uc.VolumeFileService.
- `test_workspace_service.py` — Tests for back.core.databricks.WorkspaceService.

### `units/domain` (20)

- `test_bridge_resolve_navbar.py` — Bridge /resolve redirect must bust the navbar domain-identity cache.
- `test_change_audit.py` — Tests for the ontology/mapping change-audit trail.
- `test_column_diff.py` — Tests for the shared column-diff helper used by metadata refresh preview.
- `test_design_views.py` — Unit tests for Domain design-view management methods.
- `test_domain_document_count.py` — Domain document counts come from the Lakebase Knowledge Store.
- `test_domain_neo4j_connection_picker.py` — Contract tests: Domain → General Neo4j connection picker wiring.
- `test_domain_service.py` — Tests for back.objects.domain.Domain.
- `test_domain_session.py` — Tests for DomainSession.
- `test_home_service.py` — Tests for home service module.
- `test_home_service_navbar_branding.py` — HomeService navbar branding context tests.
- `test_knowledge_pages_selection.py` — Domain.info.knowledge_pages selection round-trip.
- `test_list_schema_tables_object_kind.py` — list_schema_tables_result surfaces object_kind (metric views included).
- `test_load_domain_from_uc_perf.py` — load_domain_from_uc must stay lean: no eager OWL/sims, one session save.
- `test_metadata_refresh_diff.py` — Tests for the metadata-refresh diff on both the async and sync paths.
- `test_metadata_removal_guard.py` — Tests for the data-source deletion guard on Domain metadata removal.
- `test_payload_version_select.py` — Loaded domain version must pin graph/object slice selection.
- `test_session_debug_masking.py` — The DEBUG-only session dump must never print a Databricks token.
- `test_version_capabilities.py` — Tests for server-computed version-card action capabilities.
- `test_version_status_cache.py` — Tests for back.objects.domain.version_status – TTL cache.
- `test_workflow_domain.py` — Workflow tests: create domain -> set ontology -> set mapping -> export -> import -> verify.

### `units/dtwin` (42)

- `test_analytics_job_status.py` — Why job mode is unavailable has to reach the user, not just the logs.
- `test_build_objects.py` — Build → Objects: per-backend inventory of the current context version.
- `test_class_action_entries.py` — Allow-list shape for UC function vs Job class actions.
- `test_cohort_builder.py` — Tests for the CohortBuilder pipeline (Stages 1–6 + materialisation).
- `test_cohort_models.py` — Tests for cohort discovery dataclasses (validation + round-trip).
- `test_databricks_build_info_materialization.py` — `GET /dtwin/databricks-build/info` has to say how `…_data` is built.
- `test_dataquality_snapshot.py` — DataQualitySnapshot: CTAS from the gateway VIEW, drop, fallback.
- `test_detached_domain.py` — Cross-context reads must not switch the context loaded in the user's session.
- `test_detect_run_history.py` — Community and Pattern Detect tasks write one run-history row each.
- `test_digitaltwin_api.py` — Tests for the Knowledge Graph API module (api.routers.digitaltwin).
- `test_domain_stats.py` — `collect_domain_stats` — the stat block recorded with a build run.
- `test_dq_sql_builder.py` — QualitySqlBuilder: legacy SQL builders for SHACL-style quality checks.
- `test_dq_sql_checks.py` — SqlQualityChecks: SHACL / IF-THEN / decision-table / aggregate SQL data-quality runs.
- `test_dtwin_analytics.py` — Tests for the analytics entry point on DigitalTwin.
- `test_dtwin_cohort.py` — Tests for DigitalTwin cohort discovery domain methods (CRUD + UC helpers).
- `test_dtwin_service.py` — Tests for :mod:`back.objects.digitaltwin` domain module.
- `test_entity_business_rules.py` — Entity business rules: IF-THEN rules referenced from a class and triggered on one entity.
- `test_filter_expand.py` — Contracts for optimized and fallback Explorer graph expansion.
- `test_filter_preview_entity_search.py` — DigitalTwin Preview contracts for the entity-search fast path.
- `test_graph_status_probe_failure.py` — A failed graph probe must not be cached as a confirmed "Graph not prepared".
- `test_graph_versions.py` — Certified / Original triple counts and derived breakdown for /sync/stats.
- `test_inferred_breakdown_api.py` — Route tests for GET /dtwin/reasoning/inferred/breakdown.
- `test_internal_triples_find_api.py` — Backward-compatibility guards for internal /dtwin/triples/find.
- `test_job_action_service.py` — JobActionService starts TaskManager tasks and debounce in-flight runs.
- `test_metrics_history.py` — The analytics run-history endpoint behind Knowledge Graph -> Runs.
- `test_no_llm_gating.py` — Contract tests for strict Graph-route LLM gating.
- `test_node_context_virtual_attributes.py` — Virtual attributes inside the node-context resolution.
- `test_node_shacl_service.py` — Entity-scoped SHACL facet check (`.planning/entity-shacl-facets/SPEC.md`).
- `test_purge_materialized_inferences.py` — API contracts for source-safe materialized inference purging.
- `test_reference_bridge.py` — Derived bridge of a reference class (Studio "Link to source").
- `test_run_inference_task.py` — Materialisation follows the options, not the caller's identity.
- `test_triplestore_factory.py` — Tests for the merged graph DB factory (auto-resolve + view paths).
- `test_twin_analytics.py` — TwinAnalytics: community detection payload, job-metrics wiring through the Build warehouse, metric series read-back, interpretation and KG indicator.
- `test_twin_background_tasks.py` — TwinBackgroundTasks: TaskManager progress / completion / failure contracts for build, adjacency refresh, data quality, graph metrics and inference.
- `test_twin_build_prepare.py` — TwinLakehouseBuild session preparation, inferred-triple materialisation (Delta + graph; literal attribute triples go to the graph, not Delta) and Knowledge Graph stats assembly.
- `test_twin_inferred_materialize_removals.py` — Materialise applies a removal-only run and reports how many triples it hid.
- `test_twin_mapping.py` — TwinMapping: SELECT column extraction, VIEW error diagnosis, entity / relationship mapping augmentation from config, and SPARQL-on-Spark.
- `test_twin_sandbox_sparql.py` — SPARQL over a ready simulation sandbox snapshot.
- `test_twin_store_cache.py` — TwinStoreCache: per-section TTL cache, pending existence skeleton, schedule → last_build sync, and the live Lakebase / Neo4j existence probes.
- `test_virtual_attribute_service.py` — Virtual attribute declaration reading and on-demand computation.
- `test_virtual_entity_graph_checks.py` — Graph-side checks for virtual (reference) entities.
- `test_virtual_entity_service.py` — Attributes of a virtual (reference) entity, read from its source context.

### `units/e2e` (1)

- `test_scenario_campaign_wiring.py` — Contracts so the live scenario campaign actually drives 0.9 Generate.

### `units/examples` (3)

- `test_example_customer.py` — Checks on the shipped `examples/example_customer` folder.
- `test_mcp_bench_example.py` — Unit tests for `resources/examples/mcp_bench.py` (MCP benchmark harness, PR #193).
- `test_mcp_client_example.py` — Unit tests for `resources/examples/mcp_client.py` (reference MCP client, PR #193).

### `units/front` (215)

- `test_activity_center_contract.py` — Navbar Activity Center combines tasks and notifications.
- `test_add_data_assets_dialog.py` — Contract tests for the single "Add Data Assets" dialog (Domain > Unity Catalog).
- `test_adjacency_refresh_ui.py` — Frontend contracts for adjacency-only refresh actions.
- `test_admin_only_domain_create.py` — Create Domain is Admin (CAN_MANAGE) only — UI contracts.
- `test_align_iris_ui.py` — Studio General tab: the "Align IRIs on Base URI" action (source contracts).
- `test_analytics_dashboard.py` — The Analytics section follows the project's asset-split convention.
- `test_analytics_stale_result_gate.py` — Analytics must not show a stored result for a graph that no longer exists.
- `test_analytics_unavailable_metrics.py` — The analytics node-detail table must not print uncomputed metrics as 0.0000.
- `test_app_switcher_contract.py` — Unified-chrome Databricks-style app switcher (9-dot, after Close/Save).
- `test_automap_button_busy.py` — Batch Auto-Map submit buttons show a spinner and are disabled while the job is sent.
- `test_axioms_list_ui.py` — Expressions & Axioms lists share the Business Rules Complex card style.
- `test_backend_brand_icons.py` — Backend selectors use local, color brand icons at Bootstrap-icon size.
- `test_build_automap_cta.py` — Build readiness proposes Auto-Map when Mapping is not ready.
- `test_build_automap_one_click.py` — Graph -> Build: Auto-Map runs in one click (async, trigger disabled with a spinner).
- `test_build_inferred_tab_contract.py` — Contract tests for the Build → Inferred tab markup and loader wiring.
- `test_business_rules_list_ui.py` — Business Rules list UI: Simple-tab toolbar + shared Complex card style.
- `test_business_rules_removal_ui.py` — Complex rule editor: the Removal rule type is read from the query (preview, save gate).
- `test_button_design_contract.py` — Button design contract: focus states, size ramp, clusters and CTA hierarchy.
- `test_clarity_design_contract.py` — Clarity design contract for shell tokens and immutable chrome.
- `test_class_actions_ui.py` — Contracts for the class Actions UI (ontology authoring + Graph Explorer).
- `test_cockpit_inference_count.py` — UI contracts for the Cockpit materialized-inference metric.
- `test_cohort_run_busy_buttons.py` — Preview and Materialise show an in-button spinner and stay disabled while the request runs.
- `test_cohorts_runs_tabs_contract.py` — Static contract for Intelligence → Configuration → Cohorts (Design / Runs tabs).
- `test_complex_rule_assistant_question.py` — Complex rule assistant: the question behind the offered answers is always shown.
- `test_create_version_ungated.py` — New Version must stay available regardless of ontology/mapping readiness.
- `test_data_assets_import_limit.py` — Settings → Global data-assets import limit (default 40).
- `test_databricks_page_panel_contract.py` — Sidebar pages render like Databricks pages: one white bordered panel that holds the title, subtitle and body, with Databricks page typography.
- `test_databricks_runs_list_contract.py` — Run-history lists follow the Databricks Jobs → Runs list.
- `test_dataquality_header_buttons.py` — Contract: Ontology → Data Quality header exposes a primary "+ Add" button.
- `test_date_time_format.py` — Date/time display format: `YYYY/MM/DD HH:MM:SS` everywhere in the UI.
- `test_domain_apply_button.py` — Contract tests for the Apply button on the Configuration and Context Backend pages.
- `test_domain_audit.py` — Structural contracts for Domain → Audit trail.
- `test_domain_documents_ui.py` — UI contracts for the Documents page (parse status, retry, purge, view).
- `test_domain_load_redirect.py` — Loading a domain always lands on Context → Home.
- `test_domain_loading_overlay.py` — Contract: Context open/create/validate keeps a loading overlay until chrome paints.
- `test_domain_metadata_save.py` — Contracts for Data Sources table-details persistence.
- `test_domain_mytasks_query_history.py` — UI contracts for the shared work-list template (Databricks Query History style).
- `test_domain_pages_contract.py` — Front contracts for Context → Pages (Genie search → Generate selection).
- `test_domain_save_no_confirm.py` — Contract: domain Save persists immediately without a confirmation modal.
- `test_domain_versions_cards.py` — Tests for domain versions cards (25 test cases).
- `test_dq_condition_builder.py` — Contract: the Data Quality IF block reuses the shared condition rows.
- `test_dq_progress_log.py` — Data Quality run UI shows a scrollable activity log from task.log_entries.
- `test_dq_property_resolver.py` — Behaviour of the Data Quality property resolver, executed with node.
- `test_dq_property_scope.py` — Contract: the Data Quality rule popup only offers the target entity's properties.
- `test_dq_result_row.py` — A data quality check that did not run must not report a pass rate.
- `test_dq_rule_checkboxes.py` — Data quality lists every rule a run executes, one row per rule.
- `test_dq_run_payload.py` — The run request always names the selected dimensions.
- `test_edit_lock_auto_resume_contract.py` — Contract for the edit-lock auto-resume after an idle expiry (edit-lock.js).
- `test_entity_business_rules_ui.py` — Contracts for entity inference rules (IF-THEN) in the Studio Behaviour tab + Graph Explorer.
- `test_entity_detail_full_iri.py` — Regression contract: entity detail headers show the full IRI, never a cut-in-the-middle one.
- `test_entity_import_ui.py` — Studio Import entity — JS helpers executed with node, plus source contracts.
- `test_entity_panel_sections.py` — Contracts for the shared section layout inside the entity panel tabs.
- `test_entity_panel_tabs.py` — Contracts for the Ontology Studio entity panel tabs.
- `test_explorer_camera_fit.py` — Contracts for KG Explorer camera fit: selected node + neighbors, not a tight zoom.
- `test_explorer_clusters_readonly.py` — Explorer visualizes materialized clusters; it does not run detection.
- `test_explorer_context_menu_placement.py` — The Explorer right-click menus stay inside the viewport wherever you click.
- `test_explorer_detail_sections.py` — Contracts for the KG Explorer Details tab: sections start collapsed, except Attributes.
- `test_explorer_find_path.py` — Contracts for KG Explorer Find Path (shortest paths on the loaded graph).
- `test_explorer_groups_default.py` — Contract for the KG Explorer: ontology groups start expanded.
- `test_explorer_highlight_search_value.py` — Contracts for the Explorer Filter-tab highlight control next to Search Value.
- `test_explorer_loading_overlay.py` — Contracts for Explorer's shared blocking canvas loading overlay.
- `test_explorer_match_default.py` — Contracts for Explorer Search match-type defaults.
- `test_explorer_resize_handle.py` — Graph Explorer pane separator: same thin divider as Ontology / Mapping Studio.
- `test_explorer_search_timing.py` — Contracts for Explorer's latest-search timing breakdown.
- `test_explorer_simulation_select.py` — Explorer can switch the graph source to a ready simulation sandbox.
- `test_explorer_type_dropdown.py` — The Explorer filter's entity-type list must not recount the graph on open.
- `test_explorer_unlinked_nodes.py` — Explorer must not keep typed subjects that have no remaining edges.
- `test_frontend_xss_hardening.py` — Frontend XSS hardening and dead-code contracts.
- `test_graph_virtual_entity_nodes.py` — The graph must show relationships whose target is a virtual (reference) entity.
- `test_help_center_jsonld.py` — Help Center and About page must advertise W3C JSON-LD support.
- `test_help_center_menu_sync.py` — Help Center workflow copy must stay in sync with menu_config.json.
- `test_help_center_neo4j.py` — Help Center static copy must name all Graph DB backends, including Neo4j.
- `test_identity_scope_ui.py` — UI contracts for Domain → General → Instance IRI scope.
- `test_if_then_attribute_conditions.py` — Contract: IF-THEN attribute conditions offer every selected IF entity.
- `test_if_then_remove_editor.py` — Simple-rule editor: a Remove rule can name a relationship that is also a condition.
- `test_if_then_retraction_ui.py` — Simple (IF-THEN) editor: the Assert / Remove action for the THEN part.
- `test_if_then_text_pane.py` — Source contracts for the Business Rules SHACL-AF text modal.
- `test_inherited_relations_ui.py` — Source contracts for inherited outgoing relations (Studio, Mapping, panels).
- `test_intelligence_discuss_buttons.py` — Discuss button wiring for Intelligence → Communities, Patterns, Scenarios, Compare.
- `test_intelligence_page_contract.py` — Static contract for the Simulation page (menu 5).
- `test_kg_access_info.py` — UI contract for the Knowledge Graph tab's Data Access & Permissions block.
- `test_kg_graph_source.py` — Query and Chat reuse Explorer's live / inferred / sandbox graph picker.
- `test_kg_readiness_indicator.py` — Contract tests for Knowledge Graph readiness indicator UI.
- `test_kg_section_headers.py` — KG section headers omit domain/graph-DB chrome already shown in the navbar.
- `test_knowledge_graph_icon.py` — Knowledge Graph icon must stay distinct from Domain.
- `test_lakebase_object_grouping.py` — Contracts for grouping Lakebase physical objects by domain/version.
- `test_lakehouse_build_loading_state.py` — Contracts for the Lakehouse Build initial loading state.
- `test_lakehouse_materialization_ui.py` — UI contracts for the Lakehouse Materialization option.
- `test_llm_endpoint_picker.py` — Structural contracts for the shared LLM endpoint picker.
- `test_loaded_uc_assets_deferred_rights.py` — Loaded Unity Catalog Assets: two-phase paint + reload spinner contracts.
- `test_manual_mapping_column_state.py` — Regression contracts for manual mapping column assignments.
- `test_manual_mapping_panel_host.py` — Studio Visual and List share one mapping pane (`#panelBody`).
- `test_map_context_menu_tabs.py` — Contract tests for Designer (D3 map) context-menu tab shortcuts.
- `test_map_relationship_dialog.py` — Contract tests for the Designer "Create Relationship" quick-create dialog (`showMapRelationshipDialog` in ontology-map.js).
- `test_mapping_automap_modal.py` — Batch Auto-Map is a modal opened from Studio / Manual / Build — not a page.
- `test_mapping_designer_loading.py` — Schema-drift re-render must not flash a second mapping-designer spinner.
- `test_mapping_designer_split_layout.py` — Contract: Mapping Designer uses Ontology-style split cards in column mode.
- `test_mapping_diagnostics_modal.py` — Mapping Diagnostics is a modal popup opened from Graph/Build when mappings are not ready.
- `test_mapping_link_direction.py` — Contract tests for relationship arrow direction in the Mapping designer.
- `test_mapping_metric_view_ui.py` — UI contract for metric-view data sources in the domain metadata picker.
- `test_mapping_r2rml_import_tab.py` — R2RML import lives in the Prepare mapping toolbar, Visual / List tabs (Mapping page merged into Prepare).
- `test_mapping_studio_tabs.py` — Mapping is merged into Graph → Management → Prepare.
- `test_mapping_unmap_keeps_exclusions.py` — Unmapping in the Mapping designer must keep hidden (excluded) items hidden.
- `test_mapping_visual_ghost_links.py` — Mapping Visual must not flash ghost/unmapped relationship SVGs on load.
- `test_mapping_visual_spinner_hang.py` — Visual spinner must not stick on "Loading mapping design...".
- `test_metadata_guard_ui.py` — Contract tests for the Data Sources deletion guard and refresh diff preview.
- `test_mobile_subnav_contract.py` — Responsive contract for the level-2 contextual navigation.
- `test_navbar_domain_badge_persistence.py` — Regression contracts for retaining the loaded-domain navbar badge.
- `test_navbar_open_context.py` — Top bar: the Context open action sits before Save.
- `test_new_domain_close_flow.py` — Contracts for closing the current domain before creating another.
- `test_new_domain_name_validation.py` — Contract: New Domain dialog rejects spaces / special characters.
- `test_no_backend_ui.py` — UI contracts for the "No Backend" (ontology-only) domain type.
- `test_no_llm_save_gate_sync.py` — Domain → General saves must synchronously refresh the No-LLM gate.
- `test_no_llm_ui_gate.py` — Structural contracts for the global fail-closed No-LLM UI gate.
- `test_notification_escaping_contract.py` — Shared toast / notification / dialog helpers escape text by default.
- `test_ontology_dataset_description.py` — Contracts for ontology external-dataset description field.
- `test_ontology_dataset_key_dropdown.py` — Contracts for ontology external-dataset key-column selection.
- `test_ontology_design_checks_contract.py` — Contract: Ontology → Sanity Checks sidebar section wiring.
- `test_ontology_entity_info.py` — Contract tests for the shared entity badges and hover card (OntologyEntityInfo).
- `test_ontology_evolve_busy_buttons.py` — Ontology → Evolve action buttons show a spinner and cannot be double-clicked.
- `test_ontology_evolve_escaping.py` — Ontology → Evolve renders backend and assistant text without injecting HTML.
- `test_ontology_evolve_page.py` — Ontology → Evolve page chrome: experimental badge, tabs and backend note.
- `test_ontology_evolve_reasons.py` — Ontology → Evolve coverage table explains every reason it can show.
- `test_ontology_evolve_run_actions.py` — Ontology → Evolve run actions: Cancel, Clean up and Delete run.
- `test_ontology_generate_wizard_staged.py` — Structural/behavior contracts for the staged three-step Generate wizard.
- `test_ontology_header_labels.py` — Contract: Entities / Relationships "+ Add" and Import tabs share one button style and name.
- `test_ontology_icon_remap_confirmation.py` — Contracts for remapping Ontology Studio entity icons after confirmation.
- `test_ontology_map_external_badge.py` — Contract tests for the "External configuration" badge on the Ontology Designer (D3.js force-directed graph, `ontology-map.js`).
- `test_ontology_map_incremental_refresh.py` — Contracts for incremental refreshes in the Ontology Designer map.
- `test_ontology_map_multi_select.py` — Contracts for Ontology Studio multi-select gestures on the D3 map.
- `test_ontology_panel_uri_display.py` — Entity and relationship side panels show the URI under the pane title.
- `test_ontology_split_panel_layout.py` — Contract: the ontology split panel mirrors the KG Explorer canvas layout.
- `test_owl_download_format.py` — Ontology → General → OWL tab previews, copies and downloads Turtle or JSON-LD.
- `test_panel_automap_busy.py` — The footer Auto-Map button of the mapping panel stays busy until the agent result is saved.
- `test_pattern_diagram_hover.py` — Static contract for the Patterns diagram hover highlight.
- `test_phase_tree_ui.py` — Contract for the shared phase tree (Graph → Inference, Simulation → Reasoning, Graph → Data quality).
- `test_purge_inferences_ui.py` — UI contracts for the shared materialized-inference purge action.
- `test_query_chat_pending_action.py` — Contract tests for the Graph Chat pending-action Confirm/Cancel card.
- `test_query_chat_rendering.py` — Contract tests for defensive Graph Chat reply rendering.
- `test_query_dataset_description.py` — Contracts for Graph Explorer external dataset display + preview.
- `test_query_language_tabs_style.py` — Static contract: Graph → Query GraphQL / SPARQL tabs match Data Quality page tabs.
- `test_reasoning_header_buttons.py` — Contract: Digital Twin Reasoning header button ordering and primary style.
- `test_reasoning_inferred_badge.py` — Inferred-tab provenance badge: if_then renders as the friendly "Simple" label.
- `test_reasoning_inferred_list_contract.py` — Business rules → Inferred tab uses the shared work-list template.
- `test_reasoning_removals_report.py` — Reasoning page: a removal-only run is reported and can be applied.
- `test_registry_backend_column.py` — Contract: Registry Browse domain table exposes a Backend column after URI.
- `test_registry_clone_contract.py` — Contracts for the Registry → Browse "Clone context" button, modal and route.
- `test_registry_contexts_table_css.py` — Contexts table layout rules must ship on every page that can host it.
- `test_registry_modal_loading.py` — Contracts for responsive Registry data loading on the Home tabs.
- `test_registry_obx_import_rename.py` — Structural contracts for Registry OBX Import-as naming.
- `test_registry_operational_status.py` — Contract: Registry Browse shows a one-line operational status.
- `test_registry_stacked_obx_modals.py` — Contracts for centered Registry child modals with stacked blur behavior.
- `test_relationship_constraints_descriptions.py` — Contract tests for the relationship panel's "Constraints" tab descriptions.
- `test_relationship_direction_picker.py` — Contract tests for the graphical direction picker in the relationship panel.
- `test_review_objects_tab_contract.py` — Contract tests for the Publication Workflow → Objects tab markup and loader wiring.
- `test_review_progressive_load.py` — Contract: Context → Review loads piece-by-piece with per-section spinners.
- `test_review_serve_card_contract.py` — Contract tests for the Publication Workflow Serve card (backend icon + planned objects).
- `test_review_workflow_checklist.py` — Contract & unit tests for the Publication Workflow Draft checklist and actionable details.
- `test_rule_links_contract.py` — Contract for rule links in the inference phase tree (rule-links spec).
- `test_rules_export_import_ui.py` — Contract for the rules export / import controls on Ontology → Business rules.
- `test_run_button_primary_contract.py` — Contract: primary "Run" action buttons on Data Quality, Graph Analytics and Communities.
- `test_runs_page.py` — Build / Analytics embed their own Runs tabs (no Graph → Runs sidebar).
- `test_schema_drift_ui.py` — Contract tests for the schema-drift surfaces in the Mapping designer.
- `test_search_cache_ui.py` — UI contracts for Domain → Serve Search cache.
- `test_section_content_white_panel.py` — Sidebar section bodies must sit on a white card under the title.
- `test_segmented_subnav_contract.py` — Static contract for the segmented level-2 workspace navigation.
- `test_serve_page_contract.py` — Context Backend page: menu entry, section wiring and the Prepare split.
- `test_settings_analytics_objects.py` — Contract tests for analytics tables in the Settings → Objects tabs.
- `test_settings_api_contract.py` — Contracts for the curated Settings → API reference.
- `test_settings_github_loading.py` — While GitHub settings load, title stays; the rest waits on the spinner.
- `test_settings_lakebase_sync_defaults.py` — Settings → Lakebase Bulk loading: Managed sync default, Snapshot-only schedule.
- `test_settings_lakehouse_health_permissions.py` — UI contracts for Settings Lakehouse permission-health and tab rails.
- `test_settings_permissions_removed.py` — Contract: Settings Admin no longer exposes a Permissions page.
- `test_settings_registry_documents_removed.py` — Contract: Settings Registry section no longer includes the Volume/documents block.
- `test_settings_registry_setup_form.py` — Contract: Settings → Registry offers a first-run setup form when no location is set.
- `test_settings_runs_page.py` — Settings -> Automation -> Runs: the cross-domain twin of the Knowledge Graph Runs page, and the removal of the Build Analytics page it replaces.
- `test_settings_schedule_page.py` — The Scheduler offers the four refresh types, and only those.
- `test_settings_subnav_hidden.py` — Settings/Home domain-chrome behavior for the return control.
- `test_settings_warehouse_split.py` — Contracts for Build and Query warehouse coordination in Settings.
- `test_shacl_facets_ui.py` — Graph Explorer contracts for entity SHACL facets (SPEC §3.5).
- `test_shared_panel_unload_flush.py` — The detail panel's pending edit must survive leaving the page.
- `test_sidebar_collapse_prepaint.py` — Sidebar must paint collapsed by default — no expand-then-collapse flash.
- `test_sidebar_content_stretch_contract.py` — Static contracts for full-height sidebar section content.
- `test_sidebar_nav_section_url.py` — SidebarNav must not lock the first URL section or leak Build `?tab=`.
- `test_simulation_fact_wizard.py` — Hypothetical-fact wizard: three steps, no inline handlers, reuses graph search.
- `test_sparql_playground_contract.py` — Static contract for Knowledge Graph Query -> SPARQL.
- `test_stacked_confirm_modal.py` — Contract: showConfirmDialog stacks above an open Bootstrap modal.
- `test_studio_views_groups_contract.py` — Contracts for Studio Business View dropdown + ontology group collapse.
- `test_subnav_dirty_contract.py` — Static contract for the Save dirty indicator in the L2 subnav.
- `test_switch_domain_modal.py` — Switch-version modal guards for read-only (PUBLISHED / IN-REVIEW) domains.
- `test_task_tracker_job_actions.py` — Navbar Background Tasks know entity_job_action.
- `test_timed_build_log_contract.py` — Contract tests for the shared timed task-log renderer wiring.
- `test_toast_alignment_contract.py` — Bottom-right toasts: icon, message and close button share one row line.
- `test_ui_branding_rendering.py` — Server-side UI branding rendering contract tests.
- `test_ui_branding_settings_contract.py` — Contracts for Settings → Configuration → UI branding section.
- `test_ui_button_styles_contract.py` — Contracts for the Create / Share button styles in Settings → UI → Theme.
- `test_unloaded_workspace_redirect.py` — Workspace HTML pages send an unloaded session straight Home.
- `test_unmap_all_ui.py` — Contract tests for Mapping "Unmap all" UI labels and wiring.
- `test_uri_rename_contract.py` — Static contract: the editor adopts the URIs the backend re-derives on rename.
- `test_user_menu_contract.py` — L1 user menu: Databricks-style avatar + Help / Report issue items.
- `test_validation_progressive_load.py` — Context → General loads per section with spinners (no full-page wait).
- `test_validation_review_style_parity.py` — Context → General (validation) shares the visual grammar of Review → Workflow.
- `test_view_mode_write_gates.py` — View-mode gates for design writes and graph refresh operations.
- `test_virtual_attributes_ui.py` — Contracts for the virtual attributes UI (authoring + Graph Explorer).
- `test_virtual_entity_attributes_ui.py` — Contracts for the Explorer's automatic attribute retrieval on virtual entities.
- `test_virtual_entity_context_menu.py` — Contracts for the Explorer node menu entry that opens a virtual entity's owning context.
- `test_virtual_entity_mapping_ui.py` — Mapping designer: virtual entities are green, cannot be mapped, and their relationships can.
- `test_virtual_entity_panel_ui.py` — Studio entity panel: a virtual entity is frozen, only Unlink stays available.
- `test_virtual_entity_source_view_ui.py` — Studio shows a virtual entity's source content (disabled), read at display time.
- `test_wizard_draft_update_queue.py` — Behavior contract: Stage 2 draft mutations are serialized through one FIFO queue in `ontology-wizard-review.js`.
- `test_wizard_review_permissions_gate.py` — Read-only/viewer gating for the staged Generate wizard's Stage 2 (Review) / Stage 3 (Complete) mutation controls.
- `test_wizard_stage_focus_management.py` — Behavior contract: stage-transition focus management in `ontology-wizard.js`'s `setWizardStage`.
- `test_worklist_style_contract.py` — Every list / grid in the app uses the shared Work-List template.
- `test_workspace_home_contract.py` — Workspace Home landings for Context, Ontology, Graph, Intelligence.
- `test_workspace_map_modal.py` — Workspace map modal contracts for the L1 Domain badge overlay.

### `units/graphdb` (35)

- `test_adjacency_sql.py` — SQL shape tests for shared adjacency helpers (no warehouse).
- `test_asserted_companions.py` — Asserted-graph companions: routing, rebuild and grouping (Delta side).
- `test_backend_hats_and_capabilities.py` — Hat typing + capability-accessor contract for the graph DB factory.
- `test_entity_search_sql.py` — SQL shape tests for the shared entity-search index helpers.
- `test_factory_build_serve_routing.py` — Build-plane / serve-plane routing of `GraphDBFactory`.
- `test_graph_access_backend.py` — GraphBackend companions: cache modes, live-graph fallback, paging.
- `test_graph_access_filter.py` — Explorer filter (GraphFilter), find paging (GraphFind), and seed SQL escaping.
- `test_graph_access_search_cache_policy.py` — SearchCachePolicy: domain switch, request override, state persistence.
- `test_graph_access_sparql_validator.py` — SPARQL playground: fail-closed read-only SELECT capability validation.
- `test_graph_access_twin_helpers.py` — Extracted twin helpers: TwinGraphAccess, TwinResolve, TwinSparqlTranslate.
- `test_graph_engine_config_keys.py` — Tests for per-backend nested graph_engine_config (lakebase / neo4j / lakehouse).
- `test_graphdb_adjacency_contract.py` — Contract tests for GraphBackend adjacency defaults and SPO fallback.
- `test_graphless_backend.py` — Contracts for the ontology-only ("No Backend") graph backend.
- `test_inferred_breakdown_sql.py` — Oracle test for the inferred breakdown SQL.
- `test_inferred_breakdown_stores.py` — Store wrappers: resolve the relation, build the SQL, run it, normalise.
- `test_lakebase_adjacency.py` — Lakebase adjacency DDL and expansion contracts.
- `test_lakebase_overrides.py` — Lakebase `__overrides` layer: DDL, views and the store's edit operations.
- `test_lakebase_serve_ops.py` — Lakebase read-only serving: DDL helpers and the `ServeOps` store mixin.
- `test_materialized_inference_purge.py` — Source-preserving purge contracts for generated graph companions.
- `test_neo4j_admin.py` — Tests for the Neo4j admin inventory methods (P5 Settings → Neo4j tabs).
- `test_neo4j_graph_model.py` — Unit tests for the pure RDF→property-graph transform (graph_model).
- `test_neo4j_roundtrip.py` — Round-trip parity test for the Neo4j typed-node model.
- `test_neo4j_store.py` — Tests for the Neo4j graph DB backend (Store).
- `test_neo4j_typed_write.py` — Tests for the typed property-graph write path (WriteOps).
- `test_obo_backends.py` — OBO identity contract across every graph backend.
- `test_overrides_behaviour.py` — Overrides layer, end to end: what an edit writes and what the graphs return.
- `test_props_sql.py` — SQL shape tests for the property companion projection.
- `test_published_serve_only.py` — A PUBLISHED version reads from its serve backend only.
- `test_removal_origin_contract.py` — Origin-aware `delete_triples` on the overlay-capable backends.
- `test_scoped_cache_refresh.py` — Scoped graph-cache refresh: a write updates only the rows of the entities it touches.
- `test_search_cache.py` — Search-cache policy for Lakehouse / Lakebase companions.
- `test_search_cache_both_graphs.py` — The search cache for both graphs, end to end on Delta and Lakebase.
- `test_serve_config.py` — Tests for the build-mode / serve-config model and the legacy normalizer.
- `test_serve_engine_config.py` — `apply_serve_overrides`: per-backend merge of Serve overrides.
- `test_sql_graph_reasoning_ops.py` — SQL shape tests for the TraversalMixin SQL reasoning ops (inverse expansion).

### `units/graphdb/delta` (12)

- `test_builder_shape_data_relation.py` — `Builder.shape_data_relation`: the Serve-time shape of `…_data`.
- `test_delta_base.py` — Tests for the Delta graph-engine Databricks client wiring.
- `test_delta_build_pipeline.py` — Regression tests for the Databricks-only triple-store build pipeline.
- `test_delta_flat_store.py` — Tests for MaterializedStore inferred companion routing.
- `test_delta_overrides.py` — Delta `…_overrides` layer: contract, SQL builders and store behaviour.
- `test_delta_overview_stats.py` — Knowledge Graph Overview must read managed companions, not the live VIEW.
- `test_delta_package.py` — Tests for graphdb/delta table naming and materialize SQL.
- `test_delta_status_probe.py` — Lakehouse status probes must not scan pass-through graph views.
- `test_graphdb_factory_delta.py` — Tests for MaterializedStore factory registration.
- `test_materialize_served.py` — SQL shape of the `…_served` pivot table.
- `test_triple_store_backend_config.py` — Tests for the per-domain graph backend resolution.
- `test_virtual_view_sql.py` — SQL and naming of the `…_virtual` view (referenced contexts' attributes).

### `units/graphdb/serve` (3)

- `test_serve_pipeline.py` — ServePipeline and its targets, driven through fakes (no warehouse, no DB).
- `test_serve_plan.py` — ServePlan: preview of the objects the next Serve creates, per backend.
- `test_serve_steps.py` — The Serve phases shown as TaskManager steps under the progress bar.

### `units/jobs` (1)

- `test_contract_demo_jobs.py` — SQL and CLI contracts for the create/delete fake-contract test Jobs.

### `units/mapping` (16)

- `test_attribute_exclusion.py` — Tests for per-attribute include/exclude functionality.
- `test_auto_assign_observability.py` — Observability of the auto-mapping agent run.
- `test_instance_identity.py` — Instance IRI scope: root-class segments and sibling collision detection.
- `test_mapping_reset_keeps_exclusions.py` — Unmapping must not silently un-hide excluded entities / relationships.
- `test_mapping_service.py` — Tests for back.objects.mapping.Mapping domain class.
- `test_parsed_document_preload.py` — Mapping preloads ready documents from the Lakebase Knowledge Store.
- `test_pge_session_extras_retention.py` — Regression: Mapping-PGE session extras stay bounded across repeated runs.
- `test_r2rml_generator.py` — Tests for R2RML mapping generator.
- `test_r2rml_parser.py` — Tests for R2RML parser.
- `test_removal_impact.py` — Tests for the data-source deletion guard's referrer lookup.
- `test_resolve_auto_assign_schema_context.py` — Auto-Map needs Unity Catalog tables; a missing-metadata error says where to load them.
- `test_schema_drift.py` — Tests for schema-drift detection against the live source table schema.
- `test_virtual_entity_mapping.py` — A virtual (reference) entity has no mapping here, but its relationships do.
- `test_virtual_entity_mapping_checks.py` — Mapping-side checks for virtual (reference) entities.
- `test_workflow_mapping.py` — Workflow tests: Build ontology config -> create mappings -> generate R2RML -> parse R2RML.
- `test_workflow_sparql.py` — Workflow tests: ontology + mapping -> R2RML -> extract -> translate SPARQL.

### `units/mcp` (13)

- `test_business_rule_tool.py` — MCP `run_entity_business_rule` tool and business-rule formatting.
- `test_domain_policy_formatting.py` — MCP directive-emphasis contracts for the per-domain context policy.
- `test_domain_policy_gating.py` — Per-domain MCP tool gating, exercised against a real FastMCP server.
- `test_find_formatting.py` — MCP /triples/find formatting contracts.
- `test_find_response_formatting.py` — MCP describe_entity formatting contracts for paging metadata.
- `test_graph_tools_mirror.py` — Drift guard between the MCP server's tool mirrors and the canonical catalog.
- `test_node_action_formatting.py` — MCP class-action formatting contracts (behavioral).
- `test_node_context_formatting.py` — MCP dataset description formatting contracts (behavioral).
- `test_published_only.py` — The MCP server reads only PUBLISHED contexts, pinned to their published version.
- `test_session_isolation.py` — Per-connection isolation of MCP session state.
- `test_shacl_facets_formatting.py` — MCP formatting contracts for entity SHACL facets (behavioral).
- `test_virtual_attribute_formatting.py` — MCP virtual attribute formatting contracts (behavioral).
- `test_virtual_entity_mcp_context.py` — MCP contracts: virtual (reference) entities are labelled with their source context.

### `units/objects` (1)

- `test_build_pipeline_materialize.py` — Tests that the Lakehouse build produces the mapped-triples relation.

### `units/ontology` (49)

- `test_business_rules.py` — Tests for all business rule enhancements.
- `test_business_rules_accept.py` — Unit tests for the business-rules accept-suggestions validation helper.
- `test_class_model_datasets.py` — Unit tests for ClassModel.normalize_datasets / primary_dataset.
- `test_conflict_detector.py` — Tests for OntologyConflictDetector and Ontology append-mode merge helpers.
- `test_dataquality.py` — Tests for SHACL data quality — service, SQL translation, in-memory evaluation, population helpers.
- `test_design_autofix_apply.py` — Unit tests for Design Autofix apply engine.
- `test_design_autofix_ops.py` — Unit tests for Design Autofix operation helpers.
- `test_design_autofix_propose.py` — Unit tests for DesignAutofix.propose orchestration.
- `test_design_autofix_rules.py` — Unit tests for mechanical Design Autofix rule planners.
- `test_design_checks.py` — Tests for ontology DesignChecks catalog.
- `test_entity_import.py` — Rules for copying entities from another registry domain (Studio Import entity).
- `test_generate_draft.py` — Tests for the durable Generate draft/contract layer (plan task 2 of `staged-ontology-generate`).
- `test_generate_workflow.py` — Tests for the Generate workflow orchestration service (plan task 4 of `staged-ontology-generate`).
- `test_generate_workflow_staged.py` — Staged Generate workflow edge cases.
- `test_if_then_builtin_defects.py` — Regression tests for the IF-THEN builtin defects behind issue #171.
- `test_if_then_engine.py` — Tests for the flat-triple SQL backend, rule parser, and SHACL rule engine.
- `test_if_then_save_validation.py` — The IF-THEN save path and the rules import share one validator.
- `test_if_then_text_codec.py` — OntoBricks IF-THEN text serialize / parse round-trips and fail-closed import.
- `test_industry_importers.py` — Tests for industry import services – catalogs and module collection (pure/unit).
- `test_inherited_relations.py` — Outgoing relation inheritance (domain-side, read-time).
- `test_iri_alignment.py` — IriAlignment: re-home the IRIs minted by OntoBricks under the context Base URI.
- `test_ontology_facade.py` — `Ontology` facade delegators introduced by the capability extract.
- `test_ontology_groups.py` — Studio entity groups: create, update, member moves and delete.
- `test_ontology_import.py` — OWL / RDFS / SHACL ingest and merge into a domain session.
- `test_ontology_owl_cleanup.py` — LLM Turtle cleanup helpers on :class:`Owl`.
- `test_ontology_rules.py` — Rule-reference validation, SHACL shape checks and business-rule refs.
- `test_ontology_service.py` — Tests for :class:`back.objects.ontology.Ontology` helpers used by ontology routes.
- `test_owl_generator.py` — Tests for OWL ontology generator.
- `test_owl_import_fidelity.py` — Round-trip fidelity for GitHub issue #194.
- `test_owl_iri_escaping.py` — Invalid stored URIs (spaces, ...) must not break Turtle OWL generation.
- `test_owl_jsonld.py` — JSON-LD export/import round-trip for OWL generation.
- `test_owl_parser.py` — Tests for OWL ontology parser.
- `test_owl_rdf_extras.py` — Tests for owl rdf extras (2 test cases).
- `test_rdf_utils.py` — Tests for back.core.w3c.rdf_utils – RDF parsing utilities.
- `test_rdfs_parser.py` — Tests for back.core.rdfs.rdfs_parser — RDFS vocabulary parsing.
- `test_reasoning.py` — Tests for the OWL 2 RL reasoner and reasoning models.
- `test_reasoning_service.py` — Tests for the ReasoningService orchestration layer.
- `test_reference_class.py` — ReferenceClass helpers: a virtual class has no entity mapping here and resolves to its source.
- `test_reference_class_edit.py` — A virtual (reference) class belongs to another context: it cannot be edited here.
- `test_rules_package.py` — Pure rules package: build, header check, upsert, per-rule validation.
- `test_rules_removal_reference.py` — Tests for rules removal reference (7 test cases).
- `test_rules_removal_roundtrip.py` — A removal rule keeps its `kind` through export, import and GitHub sync.
- `test_rules_virtual_attributes.py` — Business rules may read a virtual entity's attributes, never write its type or attributes.
- `test_shape_conditions.py` — The condition translators behind the Data Quality IF block.
- `test_sparql_service.py` — Tests for SPARQL translation and execution service.
- `test_uri_rename.py` — Renaming an ontology item re-derives its URI and keeps its mappings (DC-E06).
- `test_virtual_attributes_for_rules.py` — Business rules read a virtual entity's source attributes, live and never stored.
- `test_virtual_entity_ontology_checks.py` — Ontology-side checks for virtual (reference) entities.
- `test_workflow_owl_roundtrip.py` — Workflow tests: OWL import -> parse -> generate -> parse -> verify.

### `units/ontology/evolution` (8)

- `test_assistant.py` — Stage 4: Genie Page context, intent checks, agent alternatives → typed ops, agent loop.
- `test_coverage.py` — Coverage, join evidence, proposals, candidate application and validation (offline).
- `test_eval_runner.py` — Unit tests for tests/eval/run_agent_ontology_evolution.py and evolution_live.py.
- `test_evaluation.py` — Stage 3: arm builds, paired GraphQL evaluation, accept and the review link (offline).
- `test_evolution_router.py` — Evolve router guards: feature flag, explicit folder, middleware classification.
- `test_evolution_service.py` — Run lifecycle: explicit parent, idempotency, CAS, invalidation, cancel, stale parent.
- `test_pipeline_and_probe.py` — Pipeline stages, warehouse probe SQL, and remaining coverage branches.
- `test_review_gate.py` — The store-level review gate: Evolve evidence on submit, stale versions refused.

### `units/pge_eval` (2)

- `test_ontology_metrics.py` — Stage-1 ontology metric tests (deterministic, no LLM).
- `test_owl_evaluator_stage.py` — The owl-generator Evaluator stage (§3.5) — deterministic Stage-1 checks feeding retry_hints, with a bounded retry cap.

### `units/reasoning` (14)

- `test_full_reasoning_removals.py` — `run_full_reasoning` must carry each phase's removals into its result.
- `test_if_then_flat_cypher_translator.py` — Tests for if then flat cypher translator (1 test case).
- `test_if_then_retraction.py` — Simple (IF-THEN) retraction rules: a THEN part that removes triples.
- `test_if_then_to_shacl_regression.py` — Regression suite: IF-THEN -> SHACL-AF behavioural parity.
- `test_parallel_rule_execution.py` — Parallel rule execution must match running the rules one by one.
- `test_reasoning_service_removals.py` — `ReasoningService.materialize_inferred` applies removal rules after the inserts.
- `test_rule_iris.py` — `shorten_ontology_iris`: full ontology IRIs in a rule become `:name`; a full `<base#prop>` removal reaches the same stored predicates as the shortened form.
- `test_rule_serializer.py` — Unit tests for the IF/THEN → SHACL-AF serialiser (read-only views).
- `test_shacl_rule_engine.py` — Unit tests for the SHACL-AF rule engine.
- `test_sparql_construct_compiler.py` — Complex rules: SPARQL CONSTRUCT compiled to SQL on the flat triple table; an explicit ontology-namespace prefix (`PREFIX : <base#>`) reaches the stored data properties.
- `test_sparql_removal_rules.py` — Unit tests for sparql removal rules (FakeStore).
- `test_sparql_rule_kind.py` — A Complex rule's kind is read from its query: CONSTRUCT infers, DELETE removes.
- `test_sparql_update_compiler.py` — Tests for sparql update compiler (8 test cases).
- `test_virtual_guard.py` — Run-time guard: a business rule never writes to a virtual entity.

### `units/registry` (50)

- `test_change_event_service.py` — Tests for the RegistryService change-audit wrappers.
- `test_change_event_store.py` — Unit tests for the Lakebase change-audit store methods (mocked cursor).
- `test_comment_multiuser.py` — Multi-user comment & task scenarios (CommentService).
- `test_comment_service.py` — Tests for the collaborative comments & tasks workflow (CommentService).
- `test_document_store.py` — Contract tests for the RegistryStore document API reference implementation.
- `test_domain_cloner.py` — DomainCloner: clone one version of a context into a new V1 DRAFT context.
- `test_edit_lock_service.py` — Tests for the single-editor edit-lock orchestrator (EditLockService).
- `test_edit_lock_store.py` — Unit tests for the Lakebase edit-lock store methods (mocked cursor).
- `test_example_seeder.py` — Tests for :class:`ExampleSeeder` (seeding of `examples/*/*.obx`).
- `test_github_client.py` — Tests for GitHubClient against an in-memory fake of the GitHub Git Data API.
- `test_github_layout.py` — Tests for DomainRepoLayout — registry version document <-> repository files.
- `test_github_sync.py` — Tests for GitHubSyncService / GitHubMirror against the fake GitHub API.
- `test_lakebase_audit.py` — Real SQL of the review/validation and change-audit mixins.
- `test_lakebase_bootstrap.py` — Real SQL of :class:`Bootstrap` against a scripted cursor.
- `test_lakebase_build_runs_analytics.py` — Real SQL of the build-run trace and graph-analytics mixins.
- `test_lakebase_catalog.py` — Real SQL of :class:`Catalog` against a scripted cursor.
- `test_lakebase_collab_locks.py` — Real SQL of :class:`Collab` and :class:`EditLocks`.
- `test_lakebase_detect_runs.py` — Real SQL of the community and pattern detection run history.
- `test_lakebase_documents.py` — Real SQL of the Lakebase Knowledge Store (:class:`Documents`).
- `test_lakebase_evolution_runs.py` — Real SQL of the Ontology Evolve run store (`EvolutionRuns` mixin).
- `test_lakebase_guarded_version_delete.py` — Atomic lifecycle guard for destructive Lakebase version deletion.
- `test_lakebase_initialize_ddl.py` — Initialize must pin the registry row even when the app SP cannot run DDL.
- `test_lakebase_schedules.py` — Real SQL of :class:`Schedules` against a scripted cursor.
- `test_lakebase_simulations.py` — SQL contracts for the Lakebase simulations mixin.
- `test_lakebase_store_shared_state.py` — Process-wide Lakebase store state: registry id + lazy-heal flags.
- `test_lakebase_strict_document_listing.py` — Strict Lakebase document listing for destructive cleanup.
- `test_list_mcp_domains_published.py` — `list_mcp_domains`: the MCP surface lists and serves published contexts only.
- `test_mcp_policy_column.py` — `domains.mcp_policy` migration and round-trip contracts.
- `test_obx_format.py` — Tests for back.objects.registry.obx_format — `.obx` envelope contract.
- `test_pinned_ontology.py` — Cross-context reads serve exactly the pinned version, never the latest one.
- `test_publish_blocked_virtual_entity.py` — Guardrail: publishing is blocked when any virtual entity references an unpublished context version.
- `test_registry.py` — Tests for back.objects.registry.RegistryService — RegistryCfg and RegistryService.
- `test_registry_cache.py` — Tests for back.objects.registry.registry_cache – TTL domain cache.
- `test_registry_document_copy.py` — Version-copy contracts for the Lakebase Knowledge Store corpus.
- `test_registry_ontology_detection.py` — Unit tests for `RegistryService` helpers behind the ontology-only publish.
- `test_registry_published.py` — RegistryService PUBLISHED-resolution tests.
- `test_registry_setup.py` — First-run registry setup, run by an admin from Settings → Registry.
- `test_registry_setup_preflight.py` — Setup preflight: what the admin's own token and privileges allow, before setup runs.
- `test_registry_store.py` — Contract tests for the registry-store abstraction.
- `test_registry_version_order.py` — RegistryService orders versions numerically and tolerates malformed keys.
- `test_reopen_blocked_shared_entity.py` — Guardrail: a context sharing an entity as a virtual entity cannot go Back to Draft.
- `test_review_multiuser.py` — Multi-user review/validation scenarios (ReviewService).
- `test_review_service.py` — Tests for the ontology review/validation workflow (ReviewService).
- `test_schedule_store.py` — The scheduled-task store contract.
- `test_scheduled_serve_refresh.py` — A scheduled Serve Refresh works on the context's PUBLISHED version only.
- `test_scheduler_crud.py` — The scheduler's one CRUD path, shared by all four task types.
- `test_scheduler_tasks.py` — The scheduler's task-type registry and its single execution harness.
- `test_serve_publication.py` — Publish & Serve: target persistence, async Serve, refresh, ServeRun states.
- `test_serve_state.py` — Operational serve state: row mapping, registry columns, targeted stamping.
- `test_version_lifecycle.py` — Unit tests for the domain-version lifecycle state machine.

### `units/scripts` (16)

- `test_app_permissions_warehouse_grant.py` — Contract: post-deploy bootstrap grants CAN_USE on the bound SQL warehouse.
- `test_deploy_app_permissions_prestart.py` — The app self-permissions are restored before the apps start, not only after.
- `test_deploy_sp_auth.py` — Deploy-as-service-principal switch (scripts/_internal/_deploy-sp-auth.sh).
- `test_init_lakebase_registry.py` — Contracts for scripts/_internal/_init-lakebase-registry.py.
- `test_lakebase_perms.py` — Regression tests for the Lakebase permission bootstrap script.
- `test_lakebase_preflight.py` — Unit tests for scripts/_lakebase_preflight.py migration expectations.
- `test_lakebase_resolve_db.py` — Unit tests for scripts/_lakebase-resolve-db.py (no pytest import of bash).
- `test_marketplace_assemble.py` — Unit tests for scripts/marketplace/assemble.py.
- `test_marketplace_emulate_install.py` — Unit tests for scripts/marketplace/emulate_install.py.
- `test_marketplace_package.py` — Contract tests for the Marketplace app package (marketplace/*.yaml).
- `test_marketplace_publish.py` — scripts/marketplace/publish.py: package a ref onto the `marketplace` branch and tag it.
- `test_mcp_legacy_connection.py` — Unit tests for `scripts/_internal/_mcp_legacy_connection.py`.
- `test_pypi_repository.py` — Private Python package repository support in the deploy scripts.
- `test_run_as_sp.py` — Running both apps as the deploy service principal (APP_RUN_AS_DEPLOY_SP).
- `test_seed_examples.py` — Contracts for the example seeding hooks (deploy script and app startup).
- `test_warehouse_binding.py` — Optional SQL warehouse binding (BIND_SQL_WAREHOUSE).

### `units/session` (1)

- `test_domain_name_validation.py` — Unit tests for domain name format helpers.

### `units/settings` (41)

- `test_all_runs_endpoints.py` — The cross-domain, paginated run-history endpoints behind Settings -> Automation -> Runs.
- `test_analytics_job_toggle.py` — Settings → Global toggle for the serverless graph-analytics job.
- `test_analytics_toggle_invalidates_stats.py` — Flipping the analytics-job toggle must not leave a stale Analytics banner.
- `test_app_yaml_template.py` — Contract tests for `app.yaml.template`.
- `test_bundle_job_resource.py` — Deploy-time sanity checks for the graph-analytics bundle resource and scripts.
- `test_cloud_fetch_toggle.py` — Settings → Databricks global CloudFetch toggle.
- `test_communities_toggle.py` — Settings → Global toggle for Intelligence → Communities (on by default).
- `test_config.py` — Tests for shared.config — Settings, menu config, logging config, global config.
- `test_delta_health_permissions.py` — Tests for Settings Lakehouse Health schema-permission diagnostics.
- `test_delta_objects.py` — Tests for Delta triple-store UC object listing (Settings → Storage tab).
- `test_delta_warehouse_config.py` — Tests for Delta-specific SQL warehouse global config.
- `test_deploy_app_rename_guard.py` — An app rename is a delete, so the deploy has to say so before it happens.
- `test_deploy_instance_id.py` — INSTANCE_ID drives app name + a per-instance DAB target (separate tfstate).
- `test_evolution_toggle.py` — Settings → Global toggle for Ontology → Evolve (off by default).
- `test_github_settings.py` — Tests for Settings → GitHub (GitHubSettings).
- `test_global_config_cache.py` — GlobalConfigService must not pin the empty template after a failed read.
- `test_graph_engine_config.py` — Tests for Graph DB Engine configuration.
- `test_graph_engine_lakebase.py` — Unit tests for :class:`GraphEngineLakebaseSettings`.
- `test_graph_engine_neo4j.py` — Unit tests for :class:`GraphEngineNeo4jSettings`.
- `test_graph_engine_settings.py` — Unit tests for :class:`GraphEngineSettings` (extracted from SettingsService).
- `test_lakebase_projects.py` — Tests for Lakebase project discovery in Settings.
- `test_lakebase_provision.py` — Unit tests for the in-app Lakebase graph DB provisioner.
- `test_mcp_app_name_resolution.py` — MCP companion app name must follow deploy.config.sh (issue #137).
- `test_neo4j_settings_persistence.py` — Contract tests: Neo4j Settings form persists via registry graph_engine_config.
- `test_no_pat_in_app_mode.py` — POST /settings/save must never accept caller credentials in Databricks Apps mode.
- `test_obx_settings.py` — ObxSettings: OBX registry export / preview / import edge cases — export mode resolution, payload validation, CamelCase import naming, rename suggestion and the rename rewrite of...
- `test_schedule_endpoints.py` — The five generic schedule endpoints and their service wrappers.
- `test_settings_domain_permissions.py` — Tests for domain-permission orchestration in SettingsService.
- `test_settings_facade.py` — SettingsService facade (Extract Class refactor).
- `test_settings_jobs.py` — GET /settings/jobs lists Jobs that declare entity_id.
- `test_settings_lakebase_status.py` — Unit tests for `SettingsService._lakebase_schema_status`.
- `test_settings_obx.py` — Tests for the OBX (export/preview/import) service methods on SettingsService.
- `test_settings_permissions.py` — PermissionSettings: permissions/me, admin diagnostics, principal search, domain permission CRUD and the Teams matrix.
- `test_settings_registry.py` — RegistrySettings: UC browse probes, Lakebase registry status, Initialize, and the *Repair permissions* grant flow.
- `test_settings_registry_domains.py` — RegistryDomainSettings: domain listing, bridges, domain/version deletion, target-domain role resolution, and lifecycle status transitions.
- `test_settings_schedule.py` — ScheduleSettings: scheduled tasks (serve refresh, graph cache refresh, ...), run history, build analytics, scheduler status, and the cohort-rule picker.
- `test_settings_version_deletion.py` — Tests for settings version deletion (12 test cases).
- `test_settings_version_status.py` — Tests for the version status-change orchestration in SettingsService.
- `test_settings_warehouse.py` — WarehouseSettings: current config payload, separate Build vs Query (Delta / Lakehouse//RT) SQL warehouses, App-resource locks, connection test.
- `test_settings_workspace_ui.py` — WorkspaceUiSettings: branding (title / primary / Aurora accent / logo), navbar logo, registry cache TTL, graph limits, data-assets import limit, edit-lock TTL, analytics job tog...
- `test_ui_branding.py` — Unified UI branding persistence and service orchestration tests.

### `units/shared` (1)

- `test_llm_target.py` — Tests for shared Databricks LLM target routing.

### `units/simulation` (6)

- `test_simulation_artifacts.py` — Catalog of tables, views and graphs a simulation sandbox creates.
- `test_simulation_compare.py` — Sandbox-vs-live comparison: graph projection and facade.
- `test_simulation_core.py` — Unit tests for the what-if simulation domain package.
- `test_simulation_external_api.py` — External /api/v1/simulations router contracts.
- `test_simulation_fact_generation.py` — Apply generated hypothetical facts and check simulation result tags.
- `test_simulation_runner_api.py` — Simulation facade, background runner and internal API contracts.

### `units/ui` (4)

- `test_branding.py` — Unit tests for normalized UI branding and derived palette.
- `test_home_and_explorer_contracts.py` — Guard Home / Explorer markup so e2e assertions cannot drift again.
- `test_home_context_ecosystem.py` — Home "Context ecosystem" canvas: every context, bridges and virtual links, resizable.
- `test_ui_button_styles.py` — Create (filled) and Share (outlined) button styles: palette + CSS variables.
