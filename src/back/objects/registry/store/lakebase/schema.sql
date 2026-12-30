-- OntoBricks Lakebase registry schema (idempotent).
--
-- Applied on first ``LakebaseRegistryStore.initialize()`` call. Every
-- statement uses ``IF NOT EXISTS`` so re-applying the schema is safe.
--
-- Schema name is parameterised at runtime via psycopg's
-- ``sql.Identifier`` substitution; the literal ``__SCHEMA__`` token below
-- is replaced before execution. The default value is
-- ``ontobricks_registry``.

CREATE SCHEMA IF NOT EXISTS __SCHEMA__;
SET search_path TO __SCHEMA__;

-- ----------------------------------------------------------------
-- Registry identity (one row per OntoBricks instance/registry)
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS registries (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name            text NOT NULL UNIQUE,
    catalog         text NOT NULL,
    schema          text NOT NULL,
    volume          text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------
-- Global configuration (single-row blob; warehouse_id, base_uri, …)
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS global_config (
    registry_id     uuid PRIMARY KEY
                    REFERENCES registries(id) ON DELETE CASCADE,
    config          jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ----------------------------------------------------------------
-- Domains
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domains (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    registry_id     uuid NOT NULL
                    REFERENCES registries(id) ON DELETE CASCADE,
    folder          text NOT NULL,
    description     text NOT NULL DEFAULT '',
    base_uri        text NOT NULL DEFAULT '',
    -- Per-domain review sign-off quorum: how many distinct approvals are
    -- required before an IN-REVIEW version can be published. Always >= 1.
    review_quorum   integer NOT NULL DEFAULT 1
                    CHECK (review_quorum >= 1),
    -- Per-domain MCP policy: which MCP tools the domain publishes and how
    -- datasets / bridges / actions are surfaced. Shape:
    --   {"disabled_tools": [...],
    --    "context": {"dataset"|"bridges"|"actions": "preferred"|"disabled"}}
    -- The empty blob means "all tools exposed, every attachment normal", so
    -- pre-existing domains keep today's behaviour without a backfill.
    mcp_policy      jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (registry_id, folder)
);

CREATE INDEX IF NOT EXISTS idx_domains_registry ON domains(registry_id);

-- ----------------------------------------------------------------
-- Domain versions
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_versions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id       uuid NOT NULL
                    REFERENCES domains(id) ON DELETE CASCADE,
    version         text NOT NULL,
    info            jsonb NOT NULL DEFAULT '{}'::jsonb,
    ontology        jsonb NOT NULL DEFAULT '{}'::jsonb,
    assignment      jsonb NOT NULL DEFAULT '{}'::jsonb,
    design_layout   jsonb NOT NULL DEFAULT '{}'::jsonb,
    metadata        jsonb NOT NULL DEFAULT '{}'::jsonb,
    -- Hot fields denormalised from ``info`` for cheap listing queries.
    mcp_enabled     boolean NOT NULL DEFAULT false,
    -- Lifecycle status gating editability and API access.
    status          text NOT NULL DEFAULT 'DRAFT'
                    CHECK (status IN ('DRAFT', 'IN-REVIEW', 'PUBLISHED')),
    last_update     text NOT NULL DEFAULT '',
    last_build      text NOT NULL DEFAULT '',
    -- Operational serving state (independent of the governance ``status``):
    -- only written by targeted updates from the Serve pipeline.
    serve_backend   text NOT NULL DEFAULT '',
    serve_status    text NOT NULL DEFAULT 'not_served'
                    CHECK (serve_status IN
                           ('not_served', 'serving', 'online', 'failed')),
    last_served     text NOT NULL DEFAULT '',
    serve_error     text NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (domain_id, version)
);

CREATE INDEX IF NOT EXISTS idx_domain_versions_domain
    ON domain_versions(domain_id);
CREATE INDEX IF NOT EXISTS idx_domain_versions_mcp
    ON domain_versions(domain_id) WHERE mcp_enabled;
CREATE INDEX IF NOT EXISTS idx_domain_versions_status
    ON domain_versions(domain_id, status);

-- ----------------------------------------------------------------
-- Domain-level permissions (Viewer / Editor / Builder per principal)
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_permissions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id       uuid NOT NULL
                    REFERENCES domains(id) ON DELETE CASCADE,
    principal       text NOT NULL,
    principal_type  text NOT NULL,            -- 'user' | 'group'
    display_name    text NOT NULL DEFAULT '',
    role            text NOT NULL,            -- 'viewer'|'editor'|'builder'
    updated_at      timestamptz NOT NULL DEFAULT now(),
    UNIQUE (domain_id, principal)
);

CREATE INDEX IF NOT EXISTS idx_domain_permissions_principal
    ON domain_permissions(lower(principal));

-- ----------------------------------------------------------------
-- Recurring scheduled tasks (Knowledge Graph builds, cohort
-- materialisations, graph analytics, inference/reasoning).
--
-- ``task_type`` selects the executor; ``target_key`` narrows the
-- schedule to a sub-object of the domain when a type needs one (the
-- cohort rule id — empty string for every other type). ``config``
-- holds the type-specific options, so a new task type never needs a
-- new column. ``drop_existing`` is legacy: builds now read it from
-- ``config``; the column is kept to avoid a destructive migration on
-- live registries.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS schedules (
    id                  uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    registry_id         uuid NOT NULL
                        REFERENCES registries(id) ON DELETE CASCADE,
    task_type           text NOT NULL DEFAULT 'build',
    domain_name         text NOT NULL,
    target_key          text NOT NULL DEFAULT '',
    interval_minutes    integer NOT NULL,
    drop_existing       boolean NOT NULL DEFAULT true,
    enabled             boolean NOT NULL DEFAULT true,
    version             text NOT NULL DEFAULT 'latest',
    config              jsonb NOT NULL DEFAULT '{}'::jsonb,
    last_run            timestamptz,
    last_status         text,
    last_message        text,
    last_count          bigint NOT NULL DEFAULT 0,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT schedules_type_domain_target_key
        UNIQUE (registry_id, task_type, domain_name, target_key)
);

-- ----------------------------------------------------------------
-- Scheduled-task run history (capped server-side per schedule).
-- ``detail`` carries the per-type counters that do not fit the
-- generic ``triple_count`` (UC rows written, inferred triples, ...).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS schedule_runs (
    id              bigserial PRIMARY KEY,
    registry_id     uuid NOT NULL
                    REFERENCES registries(id) ON DELETE CASCADE,
    task_type       text NOT NULL DEFAULT 'build',
    domain_name     text NOT NULL,
    target_key      text NOT NULL DEFAULT '',
    run_ts          timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL,
    message         text NOT NULL DEFAULT '',
    duration_s      double precision NOT NULL DEFAULT 0,
    triple_count    bigint NOT NULL DEFAULT 0,
    detail          jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_schedule_runs_domain
    ON schedule_runs(registry_id, task_type, domain_name, target_key, run_ts DESC);

-- ----------------------------------------------------------------
-- Build-run trace (one immutable row per Knowledge Graph build, all
-- paths: UI session / external API / scheduler). Linked to the
-- domain row; grain is the tuple (domain_id, version). Many rows per
-- tuple are expected — the "active" build for a (domain, version) is
-- the most recent successful row by ``started_at`` (derived, no flag).
-- Powers the Runs pages (per-domain under Knowledge Graph, cross-domain
-- under Settings → Automation).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS build_runs (
    id                  bigserial PRIMARY KEY,
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    build_kind          text NOT NULL DEFAULT 'session',  -- session|api|scheduled
    status              text NOT NULL,                    -- success|error|cancelled
    message             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    started_at          timestamptz NOT NULL DEFAULT now(),
    finished_at         timestamptz,
    duration_s          double precision NOT NULL DEFAULT 0,
    triple_count        bigint NOT NULL DEFAULT 0,
    entity_count        integer NOT NULL DEFAULT 0,
    relationship_count  integer NOT NULL DEFAULT 0,
    sql_chars           integer NOT NULL DEFAULT 0,
    graph_engine        text NOT NULL DEFAULT '',
    sync_mode           text NOT NULL DEFAULT '',
    view_table          text NOT NULL DEFAULT '',
    graph_name          text NOT NULL DEFAULT '',
    task_id             text NOT NULL DEFAULT '',
    phase_times         jsonb NOT NULL DEFAULT '{}'::jsonb,
    stats               jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at          timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_build_runs_domain_version
    ON build_runs(domain_id, version, started_at DESC);

-- ----------------------------------------------------------------
-- Simulations — named what-if sandboxes per (domain_id, version).
-- ``spec`` holds scope / patches / phases; ``diff`` the capped
-- added/removed triples of the last run. The sandbox triples live in
-- the graph schema (``<graph>__sim_<id>``), never here.
-- ----------------------------------------------------------------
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

-- ----------------------------------------------------------------
-- Ontology Evolve runs — one mutable row per run (intent, coverage,
-- proposal, candidate content, evaluation) guarded by ``revision`` for
-- compare-and-swap updates, plus an append-only per-question result log.
-- Candidates live here, not in domain_versions, until a builder accepts
-- one; an accepted run records the DRAFT version it created.
-- Keep in sync with EvolutionRuns.evolution_ddl and lakebase-perms.sh
-- Step 2b; test_ddl_is_identical_in_all_three_places fails on drift.
-- ----------------------------------------------------------------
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

-- ----------------------------------------------------------------
-- Graph analytics cache — the LAST computed knowledge-graph metrics
-- result per (domain_id, version). Unlike build_runs this is a cache,
-- not a trace: a single row per tuple, replaced on every successful
-- recompute (UPSERT). Powers the asynchronous KG Analytics page and
-- the Domain Validation "Graph Structure" cockpit card, which both
-- render from this row instead of recomputing on request. The full
-- ``compute_graph_metrics`` payload lives in ``result`` so the page
-- and the AI Interpret agent can rebuild every tab from storage.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS graph_analytics (
    domain_id    uuid NOT NULL
                 REFERENCES domains(id) ON DELETE CASCADE,
    version      text NOT NULL,
    status       text NOT NULL DEFAULT 'completed',  -- completed|failed
    graph_name   text NOT NULL DEFAULT '',
    class_filter jsonb NOT NULL DEFAULT '[]'::jsonb,  -- entity types used ([]=all)
    stats        jsonb NOT NULL DEFAULT '{}'::jsonb,
    top_pagerank jsonb NOT NULL DEFAULT '[]'::jsonb,
    result       jsonb NOT NULL DEFAULT '{}'::jsonb,  -- full compute payload
    error        text NOT NULL DEFAULT '',
    task_id      text NOT NULL DEFAULT '',
    duration_ms  bigint NOT NULL DEFAULT 0,
    computed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (domain_id, version)
);

-- ----------------------------------------------------------------
-- Graph analytics run history (append-only). One immutable row per
-- analysis launched (success or failure), keyed by (domain_id,
-- version). Unlike ``graph_analytics`` (which caches only the LAST
-- full result) this keeps the lightweight metadata of every run so
-- the Analytics page can show a "History" list. Capped server-side
-- per (domain, version) to avoid unbounded growth.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS graph_analytics_runs (
    id                  bigserial PRIMARY KEY,
    domain_id           uuid NOT NULL
                        REFERENCES domains(id) ON DELETE CASCADE,
    version             text NOT NULL,
    status              text NOT NULL DEFAULT 'completed',  -- completed|failed
    class_filter        jsonb NOT NULL DEFAULT '[]'::jsonb,
    node_count          bigint NOT NULL DEFAULT 0,
    edge_count          bigint NOT NULL DEFAULT 0,
    connected_components integer NOT NULL DEFAULT 0,
    avg_degree          double precision NOT NULL DEFAULT 0,
    density             double precision NOT NULL DEFAULT 0,
    duration_ms         bigint NOT NULL DEFAULT 0,
    task_id             text NOT NULL DEFAULT '',
    error               text NOT NULL DEFAULT '',
    computed_at         timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_graph_analytics_runs_domain_version
    ON graph_analytics_runs(domain_id, version, computed_at DESC);

-- ----------------------------------------------------------------
-- Community detection run history (append-only). One row per Detect
-- task that finished, completed or failed; same shape and cap as
-- ``graph_analytics_runs``. Backs Settings → Automation → Runs.
-- ----------------------------------------------------------------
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

-- ----------------------------------------------------------------
-- Pattern detection run history (append-only). One row per Detect
-- task that finished, completed or failed; same shape and cap as
-- ``graph_analytics_runs``. Backs Settings → Automation → Runs.
-- ----------------------------------------------------------------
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

-- ----------------------------------------------------------------
-- Domain-version review / validation audit log (append-only).
-- One immutable row per workflow decision or lifecycle change:
-- submit-for-review, business-user sign-off (approve), request
-- changes, publish, reopen, or a free-text comment. ``from_status``
-- / ``to_status`` snapshot the lifecycle transition the event drove
-- ('' on pure sign-off / comment rows). The grain is the tuple
-- (domain_id, version); many rows per tuple are expected — together
-- they form the full validation history surfaced in the Domain
-- Validation page and the Home "My Tasks" worklist.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_review_events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id       uuid NOT NULL
                    REFERENCES domains(id) ON DELETE CASCADE,
    version         text NOT NULL,
    actor           text NOT NULL,
    action          text NOT NULL
                    CHECK (action IN ('submitted', 'approved',
                                      'changes_requested', 'published',
                                      'reopened', 'commented')),
    from_status     text NOT NULL DEFAULT '',   -- lifecycle status before the event
    to_status       text NOT NULL DEFAULT '',   -- lifecycle status after the event
    comment         text NOT NULL DEFAULT '',
    meta            jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_review_events_domain_version
    ON domain_review_events(domain_id, version, created_at);

-- ----------------------------------------------------------------
-- Ontology / mapping change audit log (append-only). One immutable
-- row per fine-grained design edit (class/property/mapping added,
-- updated or removed, imports, resets, ...). Edits are buffered in
-- the working session as they happen and flushed here in one batch
-- when the domain version is saved to the registry, so the trail
-- answers "who changed what, and when" for every ontology and
-- mapping mutation. ``source`` distinguishes human ('user') from
-- AI-assistant ('agent') edits. ``occurred_at`` is the real edit
-- time captured in the session buffer; ``created_at`` is the flush
-- (save-to-registry) time. Grain: (domain_id, version); many rows
-- per tuple are expected.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_change_events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id       uuid NOT NULL
                    REFERENCES domains(id) ON DELETE CASCADE,
    version         text NOT NULL,
    actor           text NOT NULL DEFAULT '',
    source          text NOT NULL DEFAULT 'user'
                    CHECK (source IN ('user', 'agent')),
    action          text NOT NULL,             -- e.g. class_added, mapping_entity_updated
    entity_type     text NOT NULL DEFAULT '',  -- class | property | shacl | if_then | ...
    entity_ref      text NOT NULL DEFAULT '',  -- uri or name of the affected entity
    summary         text NOT NULL DEFAULT '',
    meta            jsonb NOT NULL DEFAULT '{}'::jsonb,
    occurred_at     timestamptz NOT NULL DEFAULT now(),  -- real edit time (buffered)
    created_at      timestamptz NOT NULL DEFAULT now()   -- flush (save) time
);

CREATE INDEX IF NOT EXISTS idx_change_events_domain_version
    ON domain_change_events(domain_id, version, occurred_at);

-- ----------------------------------------------------------------
-- Collaborative comments — domain-wide threaded discussion. Every
-- comment belongs to the single per-(domain, version) thread. A
-- non-empty ``parent_id`` makes the row a reply within a thread.
-- Append-only; ``resolved`` closes a thread without losing history.
-- Grain: (domain_id, version).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_comments (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id   uuid NOT NULL
                REFERENCES domains(id) ON DELETE CASCADE,
    version     text NOT NULL,
    parent_id   uuid REFERENCES domain_comments(id) ON DELETE CASCADE,
    author      text NOT NULL,
    body        text NOT NULL DEFAULT '',
    resolved    boolean NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_domain_comments_lookup
    ON domain_comments(domain_id, version, created_at);

-- ----------------------------------------------------------------
-- Collaborative tasks — a personalised work item assigned to a
-- teammate, usually born from a comment (``comment_id``). Surfaced in
-- the assignee's "My Tasks" worklist. ``status`` walks
-- open -> in_progress -> done (or cancelled). Grain: (domain_id, version).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_tasks (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id   uuid NOT NULL
                REFERENCES domains(id) ON DELETE CASCADE,
    version     text NOT NULL,
    assignee    text NOT NULL,
    created_by  text NOT NULL,
    title       text NOT NULL,
    description text NOT NULL DEFAULT '',
    status      text NOT NULL DEFAULT 'open'
                CHECK (status IN ('open', 'in_progress', 'done', 'cancelled')),
    due_date    date,
    comment_id  uuid REFERENCES domain_comments(id) ON DELETE SET NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_domain_tasks_assignee
    ON domain_tasks(lower(assignee), status);
CREATE INDEX IF NOT EXISTS idx_domain_tasks_domain
    ON domain_tasks(domain_id, version);

-- ----------------------------------------------------------------
-- Domain edit locks — single-editor concurrency control for DRAFT
-- versions. One row per (domain_id, version) records who currently
-- holds the edit lock. There is no TTL / heartbeat: the lock is held
-- until the holder explicitly *closes* the domain (release), an admin
-- *takes over* (force), or the version leaves DRAFT. The holder is
-- keyed by ``holder_email`` (same user across tabs shares one lock);
-- ``holder_session`` is the browser session id, kept for display only.
-- ``heartbeat_at`` is retained for backward compatibility only and is no
-- longer read (kept to avoid a destructive migration on live registries).
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_edit_locks (
    domain_id      uuid NOT NULL
                   REFERENCES domains(id) ON DELETE CASCADE,
    version        text NOT NULL,
    holder_email   text NOT NULL,
    holder_name    text NOT NULL DEFAULT '',
    holder_session text NOT NULL DEFAULT '',
    acquired_at    timestamptz NOT NULL DEFAULT now(),
    heartbeat_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (domain_id, version)
);

-- ----------------------------------------------------------------
-- Knowledge Store documents (parse-only corpus; no UC Volume).
--
-- One row per uploaded domain document, scoped by (domain_id, version).
-- ``parsed_text`` holds the extracted markdown/plaintext consumed by
-- Generate / Mapping / the OWL-generator agent. ``source_bytes`` is the
-- TRANSIENT original upload, retained only while a binary is pending /
-- failed so the async parse task (and manual retry) can run; it is set
-- to NULL the moment the document reaches ``ready`` — the original is
-- never kept durably. ``source_hash`` (sha256 of the uploaded bytes) is
-- the fingerprint key the Generate staleness check reads.
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_documents (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    domain_id     uuid NOT NULL
                  REFERENCES domains(id) ON DELETE CASCADE,
    version       text NOT NULL,
    filename      text NOT NULL,
    source_hash   text NOT NULL,
    parser        text NOT NULL,                 -- 'ai_parse_document' | 'plaintext' | 'unsupported'
    status        text NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'ready', 'failed')),
    parsed_text   text NOT NULL DEFAULT '',
    source_bytes  bytea,
    size_bytes    bigint NOT NULL DEFAULT 0,
    output_schema text NOT NULL DEFAULT '',       -- '2.0' for binaries, '' otherwise
    error         text NOT NULL DEFAULT '',
    parsed_at     timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (domain_id, version, filename)
);

CREATE INDEX IF NOT EXISTS idx_domain_documents_lookup
    ON domain_documents(domain_id, version);
