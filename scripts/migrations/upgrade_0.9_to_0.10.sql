-- ============================================================================
-- OntoBricks Lakebase registry upgrade: 0.9.x  ->  0.10.0
-- ----------------------------------------------------------------------------
-- Single, clean, one-shot migration to the FINAL 0.10.0 registry schema. This
-- is the ONE script to run to bring a 0.9.x registry up to the complete 0.10.0
-- shape — it folds in every registry DDL delta of the 0.10.0 cycle:
--
--   * domain_versions  — operational serving-state columns for Lakehouse-first
--                        Prepare and Serve-on-Publish:
--                          - serve_backend (text, default '')
--                          - serve_status  (text, default 'not_served',
--                                           CHECK IN ('not_served', 'serving',
--                                                     'online', 'failed'))
--                          - last_served   (text, default '')
--                          - serve_error   (text, default '')
--   * simulations      — named what-if sandboxes per (domain_id, version).
--   * simulation_runs  — append-only history of what-if simulation runs.
--   * evolution_runs   — Ontology Evolve run state (guarded by revision).
--   * evolution_results — append-only per-question evaluation log for Evolve.
--   * community_runs   — append-only history of Community Detection runs.
--   * pattern_runs     — append-only history of Pattern Detection runs.
--
-- No backfill is required:
--   * Pre-existing PUBLISHED versions with serve_status = 'not_served' are
--     normalized at read time by the app as online on their legacy backend,
--     keeping live deployments working across upgrade without a rebuild.
--   * Run history tables start empty and populate from the first 0.10.0 run.
--
-- These changes mirror the canonical
-- ``src/back/objects/registry/store/lakebase/schema.sql`` and
-- ``scripts/bootstrap/lakebase-perms.sh`` Step 2b. Run this script when you
-- prefer an explicit, auditable one-shot migration (e.g. a DBA applying it
-- out-of-band as the schema/table owner).
--
-- Idempotent: safe to run multiple times. No data discarded.
-- ----------------------------------------------------------------------------
-- Usage (psql):
--   # default schema (ontobricks_registry):
--   psql "$PGURL" -f scripts/migrations/upgrade_0.9_to_0.10.sql
--
--   # custom registry schema (matches LAKEBASE_SCHEMA / REGISTRY_SCHEMA):
--   psql "$PGURL" -v reg_schema=my_registry_schema \
--        -f scripts/migrations/upgrade_0.9_to_0.10.sql
-- ============================================================================

\set ON_ERROR_STOP on

-- Resolve the target schema (override with  -v reg_schema=...  ; default below).
\if :{?reg_schema}
\else
  \set reg_schema ontobricks_registry
\endif

SET search_path TO :"reg_schema";

\echo 'Upgrading OntoBricks registry schema to 0.10.0:' :reg_schema

BEGIN;

-- 1. domain_versions — operational serving-state columns ---------------------
ALTER TABLE domain_versions
    ADD COLUMN IF NOT EXISTS serve_backend text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS serve_status  text NOT NULL DEFAULT 'not_served',
    ADD COLUMN IF NOT EXISTS last_served   text NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS serve_error   text NOT NULL DEFAULT '';

DO $serve_check$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_class t ON t.oid = c.conrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname = current_schema()
          AND t.relname = 'domain_versions'
          AND c.conname = 'domain_versions_serve_status_check'
    ) THEN
        ALTER TABLE domain_versions
            ADD CONSTRAINT domain_versions_serve_status_check
            CHECK (serve_status IN ('not_served', 'serving', 'online', 'failed'));
    END IF;
END
$serve_check$;

-- 2. simulations & simulation_runs — what-if sandboxes -----------------------
CREATE TABLE IF NOT EXISTS simulations (
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    id                  text NOT NULL,
    label               text NOT NULL DEFAULT '',
    status              text NOT NULL DEFAULT 'draft',  -- draft|running|ready|failed
    spec                jsonb NOT NULL DEFAULT '{}'::jsonb,
    diff_summary        jsonb NOT NULL DEFAULT '{}'::jsonb,
    diff                jsonb NOT NULL DEFAULT '{}'::jsonb,
    owner               text NOT NULL DEFAULT '',
    task_id             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    last_run_at         timestamptz,
    PRIMARY KEY (domain_id, version, id)
);

CREATE TABLE IF NOT EXISTS simulation_runs (
    id                  bigserial PRIMARY KEY,
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    simulation_id       text NOT NULL,
    status              text NOT NULL,                    -- success|error
    message             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    task_id             text NOT NULL DEFAULT '',
    started_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,
    duration_s          double precision NOT NULL DEFAULT 0,
    stats               jsonb NOT NULL DEFAULT '{}'::jsonb,
    owner               text NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_simulation_runs_domain_version
    ON simulation_runs(domain_id, version, started_at DESC);

-- 3. evolution_runs & evolution_results — Ontology Evolve --------------------
CREATE TABLE IF NOT EXISTS evolution_runs (
    domain_id        uuid NOT NULL
                     REFERENCES domains(id) ON DELETE CASCADE,
    id               text NOT NULL,
    parent_version   text NOT NULL,
    status           text NOT NULL DEFAULT 'CREATED',
    stage            text NOT NULL DEFAULT '',
    revision         integer NOT NULL DEFAULT 1,
    idempotency_key  text NOT NULL,
    owner            text NOT NULL DEFAULT '',
    task_id          text NOT NULL DEFAULT '',
    cancel_requested boolean NOT NULL DEFAULT false,
    manifest         jsonb NOT NULL DEFAULT '{}'::jsonb,
    intent           jsonb NOT NULL DEFAULT '{}'::jsonb,
    coverage         jsonb NOT NULL DEFAULT '{}'::jsonb,
    proposal         jsonb NOT NULL DEFAULT '{}'::jsonb,
    candidate        jsonb NOT NULL DEFAULT '{}'::jsonb,
    evaluation       jsonb NOT NULL DEFAULT '{}'::jsonb,
    accepted_version text NOT NULL DEFAULT '',
    error_code       text NOT NULL DEFAULT '',
    error            text NOT NULL DEFAULT '',
    heartbeat_at     timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (domain_id, id),
    UNIQUE (domain_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_evolution_runs_domain_parent
    ON evolution_runs(domain_id, parent_version, created_at DESC);

CREATE TABLE IF NOT EXISTS evolution_results (
    id           bigserial PRIMARY KEY,
    domain_id    uuid NOT NULL
                 REFERENCES domains(id) ON DELETE CASCADE,
    run_id       text NOT NULL,
    question_id  text NOT NULL,
    arm          text NOT NULL,
    status       text NOT NULL,
    observed     jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_evolution_results_run
    ON evolution_results(domain_id, run_id, created_at);

-- 4. community_runs & pattern_runs — Detect run history ----------------------
CREATE TABLE IF NOT EXISTS community_runs (
    id                  bigserial PRIMARY KEY,
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    status              text NOT NULL DEFAULT 'completed',  -- completed|failed
    class_filter        jsonb NOT NULL DEFAULT '[]'::jsonb,
    node_count          bigint NOT NULL DEFAULT 0,
    cluster_count       integer NOT NULL DEFAULT 0,
    converged           boolean NOT NULL DEFAULT true,
    duration_ms         bigint NOT NULL DEFAULT 0,
    task_id             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    run_page_url        text NOT NULL DEFAULT '',
    computed_at         timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_community_runs_domain_version
    ON community_runs(domain_id, version, computed_at DESC);

CREATE TABLE IF NOT EXISTS pattern_runs (
    id                  bigserial PRIMARY KEY,
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    status              text NOT NULL DEFAULT 'completed',  -- completed|failed
    anchor_type         text NOT NULL DEFAULT '',
    hop_count           integer NOT NULL DEFAULT 0,
    min_support         integer NOT NULL DEFAULT 0,
    detail_level        text NOT NULL DEFAULT '',
    anchor_count        bigint NOT NULL DEFAULT 0,
    pattern_count       integer NOT NULL DEFAULT 0,
    duration_ms         bigint NOT NULL DEFAULT 0,
    task_id             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    run_page_url        text NOT NULL DEFAULT '',
    computed_at         timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pattern_runs_domain_version
    ON pattern_runs(domain_id, version, computed_at DESC);

-- 5. Sanity check ------------------------------------------------------------
DO $check$
DECLARE
    missing_cols   text;
    missing_tables text;
BEGIN
    SELECT string_agg(w.tbl || '.' || w.col, ', ' ORDER BY w.tbl, w.col)
      INTO missing_cols
    FROM (
        VALUES
            ('domain_versions', 'serve_backend'),
            ('domain_versions', 'serve_status'),
            ('domain_versions', 'last_served'),
            ('domain_versions', 'serve_error')
    ) AS w(tbl, col)
    WHERE NOT EXISTS (
        SELECT 1
        FROM information_schema.columns c
        WHERE c.table_schema = current_schema()
          AND c.table_name = w.tbl
          AND c.column_name = w.col
    );

    SELECT string_agg(t.tbl, ', ' ORDER BY t.tbl)
      INTO missing_tables
    FROM (
        VALUES
            ('simulations'),
            ('simulation_runs'),
            ('evolution_runs'),
            ('evolution_results'),
            ('community_runs'),
            ('pattern_runs')
    ) AS t(tbl)
    WHERE NOT EXISTS (
        SELECT 1
        FROM information_schema.tables tb
        WHERE tb.table_schema = current_schema()
          AND tb.table_name = t.tbl
    );

    IF missing_cols IS NOT NULL OR missing_tables IS NOT NULL THEN
        RAISE EXCEPTION
            '0.9->0.10 upgrade incomplete — missing columns: [%], missing tables: [%]',
            coalesce(missing_cols, 'none'),
            coalesce(missing_tables, 'none');
    END IF;
END
$check$;

COMMIT;

\echo 'Done. 0.10.0 domain_versions columns present:'
SELECT table_name, column_name, data_type, column_default
FROM information_schema.columns
WHERE table_schema = :'reg_schema'
  AND table_name = 'domain_versions'
  AND column_name IN ('serve_backend', 'serve_status', 'last_served', 'serve_error')
ORDER BY column_name;

\echo 'Done. 0.10.0 registry tables present:'
SELECT table_name
FROM information_schema.tables
WHERE table_schema = :'reg_schema'
  AND table_name IN (
      'simulations',
      'simulation_runs',
      'evolution_runs',
      'evolution_results',
      'community_runs',
      'pattern_runs'
  )
ORDER BY table_name;

\echo 'Done — registry schema' :reg_schema 'is at the 0.10.0 shape.'
