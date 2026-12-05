"""DDL helpers for the synced table, writable companion table, and union view.

Both ``managed_synced`` and ``app_managed`` modes use the same three-object
Postgres layout per graph version:

- ``g_<dom>_v<n>_sync`` -- bulk-data table.
  In ``managed_synced`` it is read-only, populated by Lakeflow.
  In ``app_managed`` it is populated by the app during build (streaming from
  the Delta warehouse view) and is otherwise read-only post-build.
- ``g_<dom>_v<n>__overrides`` -- writable overrides table (see
  ``back.core.graphdb.overrides``): derived rows (reasoning, cohorts,
  communities) and user edits, each row an ``add`` or a ``del`` of a triple.
- ``g_<dom>_v<n>``       -- union view that readers query (back-compat name):
  ``(_sync UNION add rows) MINUS del rows``.
- ``g_<dom>_v<n>_asserted`` -- the same without derived rows, for the
  asserted-only reads (search cache, analytics).

The synced table mirrors the source Delta view's columns
(``subject``, ``predicate``, ``object``); the overrides table carries the full
``(subject, predicate, object, datatype, lang)`` shape plus ``op`` / ``origin``
/ ``change_id`` / ``author`` / ``created_at``. The views cast NULL ``datatype``
/ ``lang`` for the synced side so SPARQL / KG-search readers see a uniform
schema. The legacy ``__app`` companion is read once, to seed ``__overrides``.
"""

from __future__ import annotations

from typing import Any

from back.core.errors import InfrastructureError
from back.core.helpers import safe_identifier, sql_cast

# Lakeflow synced-table PK (object_hash comes from the Delta warehouse view).
LAKEFLOW_SYNC_PRIMARY_KEY: tuple[str, ...] = (
    "subject",
    "predicate",
    "object_hash",
)

_TRIPLE_TABLE_COLUMNS = """
            subject TEXT NOT NULL,
            predicate TEXT NOT NULL,
            object TEXT NOT NULL,
            object_hash BYTEA GENERATED ALWAYS AS (
                digest(coalesce(object, ''), 'sha256')
            ) STORED,
            datatype TEXT,
            lang TEXT,
            PRIMARY KEY (subject, predicate, object_hash)
"""

# Serve table: the read-only projection of the Delta ``…_served`` pivot.
# ``origin`` is ``asserted`` or ``derived`` (see ``overrides.SERVED_ORIGIN_*``);
# readers get the asserted graph by filtering on it, with no overrides table.
_SERVED_TABLE_COLUMNS = """
            subject TEXT NOT NULL,
            predicate TEXT NOT NULL,
            object TEXT NOT NULL,
            object_hash BYTEA GENERATED ALWAYS AS (
                digest(coalesce(object, ''), 'sha256')
            ) STORED,
            datatype TEXT,
            lang TEXT,
            origin TEXT NOT NULL DEFAULT 'asserted',
            PRIMARY KEY (subject, predicate, object_hash)
"""

# Overrides table: one row per (triple, op). ``op`` is part of the key so a ``del``
# row can coexist with a derived ``add`` row of the same triple (a user deleting a
# reasoned triple); the stores keep user ``add`` and ``del`` rows exclusive.
_OVERRIDE_TABLE_COLUMNS = """
            subject TEXT NOT NULL,
            predicate TEXT NOT NULL,
            object TEXT NOT NULL,
            object_hash BYTEA GENERATED ALWAYS AS (
                digest(coalesce(object, ''), 'sha256')
            ) STORED,
            datatype TEXT,
            lang TEXT,
            op TEXT NOT NULL DEFAULT 'add',
            origin TEXT NOT NULL DEFAULT 'reasoning',
            change_id TEXT,
            author TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (subject, predicate, object_hash, op)
"""

_TRIPLE_TABLE_INDEXES: tuple[tuple[str, str], ...] = (
    ("sp", "subject, predicate"),
    ("po", "predicate, object_hash"),
    ("oph", "object_hash, predicate"),
)


def _safe(name: str) -> str:
    return (safe_identifier(name) or "triples").lower()


def synced_phy(name: str) -> str:
    """Postgres table name for the read-only synced table.

    Uses a ``_sync`` suffix (not ``__sync``) so it does not collide with the union
    view identifier (:func:`view_phy`, the legacy reader-facing name).
    """
    return f"{_safe(name)}_sync"


def companion_phy(name: str) -> str:
    """Postgres table name for the writable overrides table (the "companion")."""
    return f"{_safe(name)}__overrides"


def legacy_companion_phy(name: str) -> str:
    """Postgres name of the pre-overrides ``__app`` companion (migration source)."""
    return f"{_safe(name)}__app"


def asserted_phy(name: str) -> str:
    """Postgres view name of the asserted graph (no derived rows)."""
    suffix = "_asserted"
    stem = view_phy(name)[: _PG_IDENTIFIER_MAX_BYTES - len(suffix)]
    return f"{stem}{suffix}"


def view_phy(name: str) -> str:
    """Postgres view name readers see (matches the legacy single-table name)."""
    return _safe(name)


SIM_TABLE_MARKER = "__sim_"
SIM_UNION_INFERRED_MARKER = "__smu_"
SIM_OVERLAY_MARKER = "__smp_"
SIM_BEFORE_MARKER = "__smb_"
SIM_ORIGIN_MARKER = "__smo_"
_PG_IDENTIFIER_MAX_BYTES = 63
_SIM_FAMILY_MARKERS = (
    SIM_TABLE_MARKER,
    SIM_UNION_INFERRED_MARKER,
    SIM_OVERLAY_MARKER,
    SIM_BEFORE_MARKER,
    SIM_ORIGIN_MARKER,
)


def _sim_named(name: str, sim_id: str, marker: str) -> str:
    if not (sim_id or "").strip():
        raise ValueError("Simulation id is required")
    sid = safe_identifier(sim_id.strip()).lower()
    suffix = f"{marker}{sid}"
    budget = _PG_IDENTIFIER_MAX_BYTES - len(suffix)
    if budget < 1:
        raise ValueError(f"Simulation id too long: {sim_id!r}")
    stem = _safe(name)[:budget].rstrip("_") or "g"
    return f"{stem}{suffix}"


def sim_phy(name: str, sim_id: str) -> str:
    """Postgres table name for one simulation sandbox of graph *name*.

    The result is its own physical identifier (``physical_table_id`` maps it
    to itself), so it can be passed to the store as a logical table name.
    The graph stem is trimmed so the identifier stays within Postgres's
    63-byte limit while the ``__sim_<id>`` suffix is always preserved.
    """
    return _sim_named(name, sim_id, SIM_TABLE_MARKER)


def sim_union_phy(name: str, sim_id: str) -> str:
    """Read-only view: live inferred graph with sandbox after-picture per patched predicate."""
    return _sim_named(name, sim_id, SIM_UNION_INFERRED_MARKER)


def sim_overlay_phy(name: str, sim_id: str) -> str:
    """Companion of ``(subject, predicate)`` pairs the sandbox has owned."""
    return _sim_named(name, sim_id, SIM_OVERLAY_MARKER)


def _swap_sim_marker(relation: str, marker: str) -> str:
    """Replace the first sim-family marker in *relation* with *marker*."""
    name = relation or ""
    leaf = name.split(".")[-1].strip('"')
    if marker in leaf:
        return name
    for current in _SIM_FAMILY_MARKERS:
        if current in name:
            return name.replace(current, marker, 1)
    return ""


def overlay_phy_from(relation: str) -> str:
    """Map a ``__sim_`` / ``__smu_`` identifier to its ``__smp_`` companion."""
    return _swap_sim_marker(relation, SIM_OVERLAY_MARKER)


def before_phy_from(relation: str) -> str:
    """Map a sandbox identifier to its before-picture companion (``__smb_``)."""
    return _swap_sim_marker(relation, SIM_BEFORE_MARKER)


def origin_phy_from(relation: str) -> str:
    """Map a sandbox identifier to its origin companion (``__smo_``)."""
    return _swap_sim_marker(relation, SIM_ORIGIN_MARKER)


def is_sim_phy(table: str) -> bool:
    """True when *table* is a simulation sandbox table name."""
    return SIM_TABLE_MARKER in (table or "").split(".")[-1].strip('"')


def is_sim_overlay_phy(table: str) -> bool:
    """True when *table* is a simulation overlay-key companion."""
    return SIM_OVERLAY_MARKER in (table or "").split(".")[-1].strip('"')


def is_sim_before_phy(table: str) -> bool:
    """True when *table* is a simulation before-picture companion."""
    return SIM_BEFORE_MARKER in (table or "").split(".")[-1].strip('"')


def is_sim_origin_phy(table: str) -> bool:
    """True when *table* is a simulation origin companion."""
    return SIM_ORIGIN_MARKER in (table or "").split(".")[-1].strip('"')


def is_sim_family_phy(table: str) -> bool:
    """True when *table* is the sandbox or any of its companions."""
    leaf = (table or "").split(".")[-1].strip('"')
    return any(marker in leaf for marker in _SIM_FAMILY_MARKERS)


def ensure_sim_table(cur: Any, schema: str, table: str) -> None:
    """Create a standalone simulation triple table + standard indexes."""
    ensure_pgcrypto(cur)
    _create_triple_table(cur, schema, table)


def drop_sim_table(cur: Any, table: str) -> None:
    cur.execute(f"DROP TABLE IF EXISTS {table}")


def backfill_sim_overlay_keys(cur: Any, sandbox: str, overlay: str) -> None:
    """Append-only: remember every ``(subject, predicate)`` currently in *sandbox*."""
    cur.execute(
        f"INSERT INTO {overlay} (subject, predicate, object) "
        f"SELECT DISTINCT subject, predicate, '' FROM {sandbox} "
        f"ON CONFLICT DO NOTHING"
    )


def ensure_sim_union_view(
    cur: Any, view: str, live: str, sandbox: str, overlay: str
) -> None:
    """Original Graph UNION sandbox, overlaying predicates the sandbox has owned.

    Overlay keys live in *overlay* (``__smp_``), not remaining sandbox rows, so
    a last-value ``remove`` still hides the live triple.
    """
    sql = (
        f"CREATE OR REPLACE VIEW {view} AS "
        f"SELECT l.subject, l.predicate, l.object, "
        f"NULL::TEXT AS datatype, NULL::TEXT AS lang "
        f"FROM {live} l "
        f"WHERE NOT EXISTS ("
        f"SELECT 1 FROM {overlay} k "
        f"WHERE k.subject = l.subject AND k.predicate = l.predicate"
        f") "
        f"UNION ALL "
        f"SELECT s.subject, s.predicate, s.object, s.datatype, s.lang "
        f"FROM {sandbox} s"
    )
    cur.execute(sql)


def relation_exists(cur: Any, relation: str) -> bool:
    """True when *relation* (a physical table/view id) exists in the database.

    ``to_regclass`` resolves the identifier against the session ``search_path``
    and returns ``NULL`` when the relation is absent — a cheap existence probe
    that works for both tables and views without catalog remapping.  The
    ``SELECT 1 WHERE … IS NOT NULL`` shape yields a row only when it exists, so
    the check is independent of the cursor's row factory (tuple vs dict_row).
    """
    cur.execute("SELECT 1 WHERE to_regclass(%s) IS NOT NULL", (relation,))
    return cur.fetchone() is not None


def _idx_name(table: str, suffix: str) -> str:
    base = f"g_{table}_{suffix}".lower()
    return base[:63]


# ``CREATE EXTENSION`` without a SCHEMA clause installs into the first schema
# on the session ``search_path`` — for pooled connections that is the *graph*
# schema, not ``public``. Because ``IF NOT EXISTS`` then becomes a permanent
# no-op, renaming the graph schema strands ``digest()`` out of reach forever.
# Install into ``public`` (always on the pool's search_path) and relocate a
# stranded extension, falling back to the current schema when the role may not
# write to ``public``. Nested EXCEPTION blocks run as subtransactions, so a
# permission failure cannot abort the caller's transaction.
_PGCRYPTO_ENSURE_REACHABLE = """
DO $$
DECLARE ext_schema text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pgcrypto') THEN
        BEGIN
            EXECUTE 'CREATE EXTENSION pgcrypto WITH SCHEMA public';
        EXCEPTION WHEN OTHERS THEN
            BEGIN
                EXECUTE 'CREATE EXTENSION pgcrypto';
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
        END;
    END IF;

    SELECT n.nspname INTO ext_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pgcrypto';

    IF ext_schema IS NOT NULL
       AND NOT (ext_schema = ANY (current_schemas(true))) THEN
        BEGIN
            EXECUTE 'ALTER EXTENSION pgcrypto SET SCHEMA public';
        EXCEPTION WHEN OTHERS THEN
            BEGIN
                EXECUTE format(
                    'ALTER EXTENSION pgcrypto SET SCHEMA %I', current_schema()
                );
            EXCEPTION WHEN OTHERS THEN NULL;
            END;
        END;
    END IF;
END $$
"""


def ensure_pgcrypto(cur: Any) -> None:
    """Make ``digest()`` resolvable for generated ``object_hash`` columns.

    Installs ``pgcrypto`` into ``public`` and relocates a previously
    misplaced install, then verifies ``digest`` resolves on the current
    ``search_path`` so Builds fail with an actionable message instead of
    ``function digest(text, unknown) does not exist``.
    """
    cur.execute(_PGCRYPTO_ENSURE_REACHABLE)
    cur.execute(
        "SELECT 1 FROM pg_proc p "
        "JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE p.proname = 'digest' "
        "  AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE') "
        "  AND n.nspname = ANY (current_schemas(true)) "
        "LIMIT 1"
    )
    if cur.fetchone() is None:
        raise InfrastructureError(
            "Postgres function digest() is unavailable — pgcrypto is missing, or "
            "installed in a schema outside the connection search_path and could "
            "not be relocated to public. Run `make bootstrap-lakebase` as a "
            "workspace admin (Step 1b installs and pins pgcrypto to public) on "
            "the graph database, then retry the Build."
        )


def wrap_triple_view_sql_for_lakeflow(spark_sql: str) -> str:
    """Wrap translated Spark SQL so the view exposes ``object_hash`` for Lakeflow."""
    inner = spark_sql.strip().rstrip(";")
    return (
        "SELECT subject, predicate, object, "
        f"sha2({sql_cast('object', 'STRING')}, 256) AS object_hash "
        f"FROM ({inner}) AS _ob_triples"
    )


def _table_bare_name(table_ref: str) -> str:
    return table_ref.split(".")[-1].strip('"')


def _table_exists(cur: Any, bare_name: str) -> bool:
    cur.execute(
        """
        SELECT 1
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relname = %s
          AND n.nspname = ANY(current_schemas(false))
          AND c.relkind = 'r'
        LIMIT 1
        """,
        (bare_name,),
    )
    return cur.fetchone() is not None


def _has_object_hash_column(cur: Any, bare_name: str) -> bool:
    cur.execute(
        """
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = ANY(current_schemas(false))
          AND table_name = %s
          AND column_name = 'object_hash'
        LIMIT 1
        """,
        (bare_name,),
    )
    return cur.fetchone() is not None


def upgrade_legacy_triple_table_to_object_hash(cur: Any, table_ref: str) -> None:
    """Migrate pre-0.6.2 triple tables that still key on full ``object`` text.

    ``CREATE TABLE IF NOT EXISTS`` leaves legacy companions in place; without
    this step ``ensure_graph_indexes`` fails with ``column "object_hash" does
    not exist`` when (re)building managed_synced graphs.
    """
    bare = _table_bare_name(table_ref)
    if not _table_exists(cur, bare) or _has_object_hash_column(cur, bare):
        return

    ensure_pgcrypto(cur)

    for sfx, _ in _TRIPLE_TABLE_INDEXES:
        cur.execute(f"DROP INDEX IF EXISTS {_idx_name(bare, sfx)}")

    cur.execute(
        f"ALTER TABLE {table_ref} "
        "ADD COLUMN IF NOT EXISTS object_hash BYTEA GENERATED ALWAYS AS "
        "(digest(coalesce(object, ''), 'sha256')) STORED"
    )
    cur.execute(f"ALTER TABLE {table_ref} ADD COLUMN IF NOT EXISTS datatype TEXT")
    cur.execute(f"ALTER TABLE {table_ref} ADD COLUMN IF NOT EXISTS lang TEXT")

    cur.execute(
        f"""
        DO $$ DECLARE pk_name text;
        BEGIN
          SELECT c.conname INTO pk_name
          FROM pg_constraint c
          JOIN pg_class t ON t.oid = c.conrelid
          JOIN pg_namespace n ON n.oid = t.relnamespace
          WHERE c.contype = 'p'
            AND t.relname = {bare!r}
            AND n.nspname = ANY(current_schemas(false))
          LIMIT 1;
          IF pk_name IS NOT NULL THEN
            EXECUTE format('ALTER TABLE %I DROP CONSTRAINT %I', {bare!r}, pk_name);
          END IF;
        END $$;
        """
    )
    cur.execute(
        f"ALTER TABLE {table_ref} "
        "ADD PRIMARY KEY (subject, predicate, object_hash)"
    )


def ensure_graph_indexes(cur: Any, table_ref: str) -> None:
    """Create standard graph lookup indexes on *table_ref* if absent.

    ``table_ref`` may be bare (``g_x_v1_sync``) or schema-qualified
    (``"schema".g_x_v1_sync``). Index names use the physical table name only.
    """
    table_name = table_ref.split(".")[-1].strip('"')
    for sfx, cols in _TRIPLE_TABLE_INDEXES:
        cur.execute(
            f"CREATE INDEX IF NOT EXISTS {_idx_name(table_name, sfx)} "
            f"ON {table_ref} ({cols})"
        )


def rename_graph_indexes(cur: Any, old_table: str, new_table: str) -> None:
    """Rename the standard graph indexes of *old_table* to *new_table*'s names.

    Index names derive from the table name, so a table swapped in under a new
    name must take over the names the previous table released.
    """
    old = old_table.split(".")[-1].strip('"')
    new = new_table.split(".")[-1].strip('"')
    for sfx, _ in _TRIPLE_TABLE_INDEXES:
        cur.execute(
            f"ALTER INDEX IF EXISTS {_idx_name(old, sfx)} "
            f"RENAME TO {_idx_name(new, sfx)}"
        )


def ensure_schema_writable(cur: Any, schema: str) -> None:
    """Fail fast when the session cannot use and create in the graph *schema*.

    Postgres drops a schema without ``USAGE`` from the ``search_path``, so an
    unqualified ``CREATE TABLE`` falls through to ``public`` and fails with a
    misleading ``permission denied for schema public``. This happens when the
    schema was created by another role (a local run, or the project owner).
    """
    # Row presence only: graph cursors may return dict rows or tuples.
    cur.execute(
        "SELECT 1 WHERE has_schema_privilege(%s, 'USAGE') AND has_schema_privilege(%s, 'CREATE')",
        (schema, schema),
    )
    if cur.fetchone() is None:
        raise InfrastructureError(
            f"Postgres schema {schema!r} exists but this app's role lacks USAGE/CREATE "
            "on it (the schema is owned by another role). As the Lakebase project owner run "
            "`scripts/bootstrap/lakebase-perms.sh -i <project> -b <branch> -d <database> "
            f"-s {schema} -a <app> -a <mcp-app>`, then retry the Build."
        )


def _create_triple_table(
    cur: Any, schema: str, table: str, columns: str = _TRIPLE_TABLE_COLUMNS
) -> None:
    cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
    ensure_schema_writable(cur, schema)
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
        {columns}
        )
        """
    )
    upgrade_legacy_triple_table_to_object_hash(cur, table)
    ensure_graph_indexes(cur, table)


def ensure_synced(cur: Any, schema: str, synced: str) -> None:
    """Create the ``_sync`` bulk-data table + standard B-tree indexes if absent.

    Used by the ``app_managed`` build path to provision the table that receives
    warehouse-streamed triples.  In ``managed_synced`` mode this table is
    created by Lakebase/Lakeflow instead.
    """
    ensure_pgcrypto(cur)
    _create_triple_table(cur, schema, synced)


_LAKEFLOW_SYNC_OWNER_PREFIX = "databricks_writer"


def is_lakeflow_sync_owner(owner: str) -> bool:
    """Return True when *owner* looks like a Lakeflow synced-table writer role."""
    return str(owner or "").startswith(_LAKEFLOW_SYNC_OWNER_PREFIX)


def drop_synced(cur: Any, synced: str) -> None:
    """Drop the ``_sync`` bulk-data table (``app_managed`` cleanup path).

    Uses a DO block to skip the DROP when the current session does not own the
    table.  This prevents ``PSQLException: must be owner of table`` when a
    previous ``managed_synced`` build left behind a ``_sync`` table created by
    Lakeflow under a different service principal, and the next build runs in
    ``app_managed`` mode (e.g. after a config change or a transient mode-
    resolution fallback).
    """
    bare = synced.split(".")[-1].strip('"')
    cur.execute(
        "DO $$ BEGIN "
        "  IF EXISTS ("
        "    SELECT 1 FROM pg_class c "
        "    JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"    WHERE c.relname = {bare!r} "
        "      AND n.nspname = ANY(current_schemas(false)) "
        "      AND c.relkind = 'r' "
        "      AND pg_has_role(session_user, c.relowner, 'MEMBER')"
        "  ) THEN "
        f"    EXECUTE 'DROP TABLE IF EXISTS {synced}'; "
        "  END IF; "
        "END $$"
    )


def ensure_companion(
    cur: Any,
    schema: str,
    companion: str,
    *,
    legacy: str = "",
    origin_expr: str = "'reasoning'",
) -> bool:
    """Create the writable overrides table + standard B-tree indexes if absent.

    Returns ``True`` when the table was created. A table created here is seeded
    from the legacy ``__app`` companion *legacy* (when it exists), each row
    becoming a derived ``add`` row whose ``origin`` is *origin_expr* (a SQL
    expression over the row), so no derived triple disappears on upgrade. The
    legacy table is left untouched.
    """
    ensure_pgcrypto(cur)
    existed = relation_exists(cur, companion)
    _create_triple_table(cur, schema, companion, _OVERRIDE_TABLE_COLUMNS)
    if existed:
        return False
    if legacy and relation_exists(cur, legacy):
        cur.execute(
            f"INSERT INTO {companion} "
            "(subject, predicate, object, datatype, lang, op, origin) "
            f"SELECT subject, predicate, object, datatype, lang, 'add', {origin_expr} "
            f"FROM {legacy} ON CONFLICT DO NOTHING"
        )
    return True


def _not_hidden(alias: str, companion: str) -> str:
    """``NOT EXISTS`` predicate: no ``del`` row hides the triple of *alias*."""
    return (
        f"NOT EXISTS (SELECT 1 FROM {companion} d WHERE d.op = 'del' "
        f"AND d.subject = {alias}.subject AND d.predicate = {alias}.predicate "
        f"AND d.object = {alias}.object)"
    )


def _drop_table_in_the_way(cur: Any, view: str) -> None:
    """Drop a stale TABLE occupying *view*'s name (``CREATE OR REPLACE VIEW`` cannot)."""
    bare_name = view.split(".")[-1].strip('"')
    cur.execute(
        "DO $$ BEGIN "
        "  IF EXISTS ("
        "    SELECT 1 FROM pg_class c "
        "    JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"    WHERE c.relname = {bare_name!r} "
        "      AND n.nspname = ANY(current_schemas(false)) "
        "      AND c.relkind = 'r' "
        "      AND pg_has_role(session_user, c.relowner, 'MEMBER')"
        "  ) THEN "
        f"    EXECUTE 'DROP TABLE IF EXISTS {view} CASCADE'; "
        "  END IF; "
        "END $$"
    )


def union_view_sql(view: str, synced: str, companion: str, *, asserted: bool) -> str:
    """Effective-graph (or asserted-graph) view over ``_sync`` and the overrides.

    ``(synced UNION add rows) MINUS del rows``. The synced side is NULL-padded for
    ``datatype`` / ``lang`` so the view has a uniform 5-column shape. With
    *asserted* only the user ``add`` rows are kept (no derived triples).
    """
    add_filter = "a.op = 'add'" + (" AND a.origin = 'user'" if asserted else "")
    return (
        f"CREATE OR REPLACE VIEW {view} AS "
        f"SELECT s.subject, s.predicate, s.object, "
        f"NULL::TEXT AS datatype, NULL::TEXT AS lang "
        f"FROM {synced} s WHERE {_not_hidden('s', companion)} "
        f"UNION ALL "
        f"SELECT a.subject, a.predicate, a.object, a.datatype, a.lang "
        f"FROM {companion} a WHERE {add_filter} AND {_not_hidden('a', companion)}"
    )


def stage_phy(synced: str) -> str:
    """Postgres name of the staging table swapped in for *synced* on a refresh."""
    suffix = "__stage"
    bare = synced.split(".")[-1].strip('"')
    return f"{bare[: _PG_IDENTIFIER_MAX_BYTES - len(suffix)]}{suffix}"


def served_view_sql(view: str, synced: str, *, asserted: bool) -> str:
    """Reader view over the served table (no overrides table, no union).

    The shape matches the legacy union view (``subject, predicate, object,
    datatype, lang``) so every reader keeps working. With *asserted* only the
    ``origin = 'asserted'`` rows are kept, which is what ``include_inferred=false``
    queries.
    """
    where = " WHERE s.origin = 'asserted'" if asserted else ""
    return (
        f"CREATE OR REPLACE VIEW {view} AS "
        "SELECT s.subject, s.predicate, s.object, "
        "NULL::TEXT AS datatype, NULL::TEXT AS lang "
        f"FROM {synced} s{where}"
    )


def ensure_served_views(
    cur: Any, view: str, synced: str, asserted_view: str
) -> None:
    """``CREATE OR REPLACE`` the effective and asserted reader views."""
    _drop_table_in_the_way(cur, view)
    cur.execute(served_view_sql(view, synced, asserted=False))
    cur.execute(served_view_sql(asserted_view, synced, asserted=True))


def ensure_union_view(
    cur: Any,
    view: str,
    synced: str,
    companion: str,
    asserted_view: str = "",
) -> None:
    """``CREATE OR REPLACE`` the union view that readers query.

    When *asserted_view* is given, the asserted view (no derived rows) is
    created alongside.

    If ``view`` already exists as a TABLE (e.g. from an old app-managed build
    before the managed_synced migration), it is dropped first — Postgres's
    ``CREATE OR REPLACE VIEW`` cannot replace a table with a view.
    """
    _drop_table_in_the_way(cur, view)
    cur.execute(union_view_sql(view, synced, companion, asserted=False))
    if asserted_view:
        cur.execute(union_view_sql(asserted_view, synced, companion, asserted=True))


def clear_derived(cur: Any, companion: str) -> int:
    """Delete the derived rows of *companion*, keeping every ``user`` row.

    Used on a full rebuild and on purge. Returns the number of rows deleted.
    """
    cur.execute(f"DELETE FROM {companion} WHERE origin <> 'user'")
    return cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0


def drop_companion(cur: Any, companion: str) -> None:
    cur.execute(f"DROP TABLE IF EXISTS {companion}")


def drop_view(cur: Any, view: str) -> None:
    cur.execute(f"DROP VIEW IF EXISTS {view}")
