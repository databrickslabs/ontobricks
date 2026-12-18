# SPEC: Closed-Loop Ontology Evolution Engine (SLCE v3)

- **Status:** Experimental / opt-in library & guard primitives (not yet enabled on default routers)
- **Target branch:** `0.10.0`
- **AI-feature gate (`.cursor/12-ai-feature-lifecycle.mdc`):** Not triggered on runtime code — zero files under `src/agents/**`, `src/back/core/agents/**`, or `src/mcp-server/**` are modified, and the SLCE runtime (`TemporalOverrides`, `GuardedActionService`, `evolution/closedloop/*`) executes **0 LLM calls**. LLM calls exist only in the opt-in offline/live evaluation harness (`tests/eval/ClosedLoopBenchmark.py`).

<!-- toc -->
**Contents**

- [1. Problem & State Factorization](#1-problem--state-factorization)
- [2. Naming Disambiguation](#2-naming-disambiguation)
- [3. Production Readiness & Known Gaps (Opt-In Boundary)](#3-production-readiness--known-gaps-opt-in-boundary)
- [4. Verification Plan](#4-verification-plan)
<!-- /toc -->

## 1. Problem & State Factorization

OntoBricks `0.10.0` separates static schema authoring, read-time reasoning, and class actions, but lacks a deterministic closed-loop contract for:
1. Bitemporal instance-level corrections without losing history or clobbering manual user edits.
2. Attributing failures to a single ontology layer (ABox vs Semantic vs Dynamic vs Kinetic) before proposing changes.
3. Gating Dynamic Horn rules and Kinetic action preconditions against spurious proxies, vacuous shapes, and regressions.

SLCE factorizes state into $S = (B, H, T, R, K, J)$:
- **ABox (`H`) — `TemporalOverrides` (`src/back/core/graphdb/lakebase/TemporalOverrides.py`):** Bitemporal assertion history `[valid_from, valid_to)` x `[recorded_rev, closed_rev)` with `MIN_DURABLE_AUTHORITY_SCORE = 40`, two-phase conflict arbitration, and atomic projection into canonical `_overrides` (`object_hash BYTEA GENERATED ALWAYS`, `change_id LIKE 'temporal:%'`).
- **Semantic (`T`) — `CandidateFactory` / `PairedVerifier`:** Reuses OntoBricks' existing `EVOLVE_OPS` + `CandidateFactory` + `ProposalValidator`.
- **Dynamic (`R`) — `HornRuleProposal` / `RuleInducer`:** Acyclic positive Horn rules gated by PCA, cross-cohort invariance, deduplicated counterfactual interventions, and multi-round CEGAR; persisted in `ontology["horn_rules"]` via `CandidateFactory.build_closed_loop` and consumed by `RuleInducer.materialize_document_rules`.
- **Kinetic (`K`) — `GuardedActionService` (`src/back/objects/digitaltwin/node/GuardedActionService.py`):** Zero-LLM `SERIALIZABLE` transactional guard with per-entity locks, single-use expiring HMAC-SHA256 confirmation tokens, fail-closed SHACL evaluation, and outbox recording.
- **Journal (`J`) — `EvolutionLoop` / `ClosedLoopCoordinator`:** Append-only, DB-authoritative event intake, two-stage `AttributionRouter`, and `PairedVerifier` integrity-hashed certificates.

## 2. Naming Disambiguation

- **`FactClaim`** (`back/core/graphdb/FactClaim.py`): A versioned, authority-ranked RDF assertion stored in `_overrides_history` and projected into `_overrides`. Distinct from OAuth/JWT identity claims in `back/core/auth`.
- **`ActionSpec` / `ActionRequest` / `GuardedActionService`** (`back/objects/digitaltwin/node/`): Opt-in SHACL precondition and transactional commit guard wrapping OntoBricks' existing class-declared UC Function and Databricks Job `actions` (`NodeContextService`, `JobActionService`). They do not replace the existing action registry schema.
- **`VerificationCertificate`** (`back/objects/ontology/evolution/closedloop/VerificationCertificate.py`): An **integrity hash** (unsigned SHA-256 over manifest, `patch_id`, `candidate_digest`, `event_id`, and probe outcomes) — not a cryptographic signature/attestation.

## 3. Production Readiness & Known Gaps (Opt-In Boundary)

1. **Lightweight `pre_shapes` guard (active on `NodeContextService.invoke_action`):** When a class action declares `pre_shapes`, `GuardedActionService.enforce_node_action_guard` loads triples via `GraphBackend.sql_table_reference` + `execute_query` and evaluates SHACL shapes fail-closed before UC Function / Job dispatch. Actions without `pre_shapes` pass through unchanged.
   - **Neo4j:** The guard uses SQL to load entity triples for `pre_shapes`. This lookup works with Lakehouse and Lakebase, but not with published versions served by Neo4j.
2. **Transactional guard & closed-loop routers (not yet wired into `src/api/routers/digitaltwin.py` / `src/api/routers/internal/dtwin.py`):**
   - **Persistent signing secret required:** `GuardedActionService` requires `signing_secret` or `ONTOBRICKS_ACTION_SIGNING_SECRET` (e.g. from a Databricks secret scope) and fails closed if unset.
   - **Sticky denial receipts:** Denied requests persist their receipt under `action_id`; callers must mint a fresh `action_id` per retry attempt.
   - **Outbox delivery:** `GuardedActionService` commits overrides and an outbox row before external UC Function / Job dispatch. Exactly-once external delivery requires a dedicated outbox consumer passing `action_id` as the downstream idempotency key (out of scope for this PR).
   - **Shadow-only coordination:** `ClosedLoopCoordinator.process_event` defaults to `promotion_mode="shadow_only"` (`promotable=False`) until a certificate-aware `VersionAllocator` integration is enabled.

## 4. Verification Plan

- Offline unit, architecture guardrail, and adversarial suites: `tests/units/architecture`, `tests/units/evolution/test_closed_loop_engine.py`, `tests/units/evolution/test_closed_loop_adversarial.py`, `tests/units/core/test_lakebase_flat_store.py`, `tests/units/graphdb/test_lakebase_overrides.py`, `tests/units/ontology`.
- Live Databricks evaluation harness: see `tests/eval/README.md`.
