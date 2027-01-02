"""CTAS and table lifecycle SQL for the Databricks Delta triple store.

The ``…_data`` relation comes in two shapes, chosen per domain (Domain →
General → Knowledge Graph):

* ``table`` — CTAS the gateway VIEW into a clustered Delta TABLE. A copy of
  the mapped triples, which is what makes graph reads cheap and Graph
  Analytics scannable.
* ``view`` — a pass-through VIEW over the gateway VIEW. No copy at all: reads
  re-run the R2RML SQL against the source tables and always see live data.

Only the inferred companion is a TABLE in both modes — reasoning and cohort
triples have no source to be derived from.
"""

from __future__ import annotations

from typing import Any, Literal

from back.core.errors import InfrastructureError, OntoBricksError
from back.core.graphdb.adjacency import typed_in_select, typed_out_select
from back.core.graphdb.entity_search import (
    entity_search_select,
    is_missing_relation_error,
    is_view_not_table_error,
)
from back.core.graphdb.overrides import (
    DURABLE_ORIGINS,
    OP_ADD,
    OP_DEL,
    ORIGIN_USER,
    SERVED_ORIGIN_ASSERTED,
    SERVED_ORIGIN_DERIVED,
    validate_hide_origin,
)
from back.core.graphdb.props import props_select
from back.core.helpers import SAFE_SQL_IDENT, sql_escape, validate_table_name
from back.core.logging import get_logger

logger = get_logger(__name__)


def run_sql(client: Any, sql: str) -> Any:
    """Execute DDL/DML on a warehouse client.

    Classic ``SQLWarehouse`` exposes ``execute_statement``. Databricks Apps
    use ``StatementExecutionWarehouse``, which historically only had
    ``execute_query`` — both now implement ``execute_statement``. Fall back
    to ``execute_query`` for older/test doubles.
    """
    stmt = getattr(client, "execute_statement", None)
    if callable(stmt):
        return stmt(sql)
    query = getattr(client, "execute_query", None)
    if callable(query):
        return query(sql)
    raise AttributeError(
        f"{type(client).__name__} has neither execute_statement nor execute_query"
    )


def build_ctas_sql(view_fqn: str, table_fqn: str) -> str:
    """Spark SQL to materialize triples from a VIEW into a clustered Delta TABLE.

    Databricks RTAS does not allow an explicit column schema alongside ``AS SELECT``;
    types are inferred from the source VIEW.
    """
    validate_table_name(view_fqn)
    validate_table_name(table_fqn)
    return (
        f"CREATE OR REPLACE TABLE {table_fqn} USING DELTA "
        "CLUSTER BY (predicate, subject) "
        f"AS SELECT subject, predicate, object FROM {view_fqn}"
    )


def build_data_view_sql(view_fqn: str, data_fqn: str) -> str:
    """Spark SQL for a pass-through VIEW over the gateway VIEW (no data copy).

    The columns are listed rather than ``SELECT *`` so the relation keeps the
    same three-column shape as its materialized counterpart whatever the
    gateway VIEW grows.
    """
    validate_table_name(view_fqn)
    validate_table_name(data_fqn)
    return (
        f"CREATE OR REPLACE VIEW {data_fqn} AS "
        f"SELECT subject, predicate, object FROM {view_fqn}"
    )


def build_adj_ctas_sql(
    spo_fqn: str, adj_fqn: str, direction: Literal["out", "in"]
) -> str:
    """Spark SQL to materialize an adjacency table from an SPO relation."""
    validate_table_name(spo_fqn)
    validate_table_name(adj_fqn)
    if direction == "out":
        select_sql = typed_out_select(spo_fqn)
        cluster_key = "src, predicate"
    elif direction == "in":
        select_sql = typed_in_select(spo_fqn)
        cluster_key = "dst, predicate"
    else:
        raise ValueError(f"Unsupported adjacency direction: {direction}")
    return (
        f"CREATE OR REPLACE TABLE {adj_fqn} USING DELTA "
        f"CLUSTER BY ({cluster_key}) "
        f"AS {select_sql}"
    )


def build_entity_search_ctas_sql(spo_fqn: str, search_fqn: str) -> str:
    """Spark SQL to materialize the entity-search companion."""
    validate_table_name(spo_fqn)
    validate_table_name(search_fqn)
    return (
        f"CREATE OR REPLACE TABLE {search_fqn} USING DELTA "
        "CLUSTER BY (type_uri, label_lc) "
        f"AS {entity_search_select(spo_fqn)}"
    )


def set_bloom_filter_columns(client: Any, table_fqn: str, columns: str) -> None:
    """Best-effort Delta Bloom filters on lowercase search columns."""
    validate_table_name(table_fqn)
    try:
        run_sql(
            client,
            f"ALTER TABLE {table_fqn} SET TBLPROPERTIES ("
            f"'delta.bloomFilter.columns' = '{columns}')",
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Bloom filter TBLPROPERTIES failed for %s: %s", table_fqn, exc)


def build_props_ctas_sql(spo_fqn: str, props_fqn: str) -> str:
    """Spark SQL to materialize the typed-subject property companion."""
    validate_table_name(spo_fqn)
    validate_table_name(props_fqn)
    return (
        f"CREATE OR REPLACE TABLE {props_fqn} USING DELTA "
        "CLUSTER BY (subject) "
        f"AS {props_select(spo_fqn)}"
    )


OVERRIDE_COLUMNS = (
    "subject, predicate, object, op, origin, change_id, author, created_at"
)


def build_ensure_overrides_sql(table_fqn: str) -> str:
    """Empty ``…_overrides`` TABLE: add / del rows applied over ``…_data``."""
    validate_table_name(table_fqn)
    return (
        f"CREATE TABLE IF NOT EXISTS {table_fqn} "
        "(subject STRING, predicate STRING, object STRING, "
        "op STRING, origin STRING, change_id STRING, author STRING, "
        "created_at TIMESTAMP) USING DELTA "
        "CLUSTER BY (predicate, subject)"
    )


def _row_key_match(left: str, right: str) -> str:
    return (
        f"{left}.subject = {right}.subject "
        f"AND {left}.predicate = {right}.predicate "
        f"AND {left}.object = {right}.object"
    )


def _overrides_rows(overrides_fqn: str, where: str) -> str:
    return f"SELECT subject, predicate, object FROM {overrides_fqn} WHERE {where}"


def _merged_select(base_fqns: list, add_where: str, overrides_fqn: str) -> str:
    """Base relations plus the ``add`` rows selected by *add_where*, minus ``del`` rows.

    The one shape every graph relation shares: a bag union of the base relations
    and the chosen override rows, with the hidden triples anti-joined away.
    """
    base = " UNION ALL ".join(
        f"SELECT subject, predicate, object FROM {fqn}" for fqn in base_fqns
    )
    return (
        "SELECT u.subject, u.predicate, u.object FROM ("
        f"{base} "
        "UNION ALL "
        f"{_overrides_rows(overrides_fqn, add_where)}"
        ") u "
        "LEFT ANTI JOIN ("
        f"{_overrides_rows(overrides_fqn, f'op = {_lit(OP_DEL)}')}"
        ") d ON "
        f"{_row_key_match('u', 'd')}"
    )


def build_union_view_sql(
    graph_fqn: str, data_fqn: str, overrides_fqn: str, virtual_fqn: str
) -> str:
    """Effective graph: mapped triples and virtual entities' attributes, plus
    ``add`` rows, minus ``del`` rows. Rules and Explorer read this relation."""
    for fqn in (graph_fqn, data_fqn, overrides_fqn, virtual_fqn):
        validate_table_name(fqn)
    select = _merged_select(
        [data_fqn, virtual_fqn], f"op = {_lit(OP_ADD)}", overrides_fqn
    )
    return f"CREATE OR REPLACE VIEW {graph_fqn} AS {select}"


def _durable_origins_sql() -> str:
    """SQL list literal for :data:`DURABLE_ORIGINS` (e.g. ``'user'``)."""
    return ", ".join(_lit(origin) for origin in DURABLE_ORIGINS)


def build_asserted_view_sql(
    asserted_fqn: str, data_fqn: str, overrides_fqn: str, virtual_fqn: str
) -> str:
    """Asserted graph: mapped and virtual triples plus durable ``add`` rows, minus ``del``.

    Virtual attributes are facts of their source context, so they are asserted
    here. Derived triples (reasoning, cohorts, communities) are left out: this is
    the scope Graph Analytics and Data Quality score, and the Original Graph.
    """
    for fqn in (asserted_fqn, data_fqn, overrides_fqn, virtual_fqn):
        validate_table_name(fqn)
    select = _merged_select(
        [data_fqn, virtual_fqn],
        f"op = {_lit(OP_ADD)} AND origin IN ({_durable_origins_sql()})",
        overrides_fqn,
    )
    return f"CREATE OR REPLACE VIEW {asserted_fqn} AS {select}"


_RDF_TYPE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type"
_RDFS_LABEL = "http://www.w3.org/2000/01/rdf-schema#label"


def _empty_virtual_select() -> str:
    """Zero-row relation with the graph's three STRING columns."""
    return (
        "SELECT CAST(NULL AS STRING) AS subject, "
        "CAST(NULL AS STRING) AS predicate, "
        "CAST(NULL AS STRING) AS object LIMIT 0"
    )


def build_virtual_placeholder_sql(virtual_fqn: str, *, replace: bool) -> str:
    """The ``…_virtual`` VIEW with no rows (no virtual entity, or not linked yet).

    ``…_graph`` and ``…_asserted`` reference ``…_virtual`` unconditionally, so it
    must always exist. ``replace=False`` only creates it when missing.
    """
    validate_table_name(virtual_fqn)
    head = "CREATE OR REPLACE VIEW" if replace else "CREATE VIEW IF NOT EXISTS"
    return f"{head} {virtual_fqn} AS {_empty_virtual_select()}"


def _virtual_predicate(alias: str, ns: str) -> str:
    """The predicate of *alias*, rewritten into the context's data namespace *ns*.

    The source's predicates keep their local name: a business rule reads a
    virtual attribute under the predicate it would use for its own.
    ``rdf:type`` and ``rdfs:label`` are kept verbatim so Explorer search,
    ``…_entity_search`` and type filters see virtual entities.
    """
    if not ns:
        return f"{alias}.predicate"
    return (
        f"CASE WHEN {alias}.predicate IN ({_lit(_RDF_TYPE)}, {_lit(_RDFS_LABEL)}) "
        f"THEN {alias}.predicate "
        f"ELSE CONCAT({_lit(ns)}, REGEXP_EXTRACT({alias}.predicate, '[^/#]+$', 0)) END"
    )


def _prefix_match(expr: str, prefixes: list) -> str:
    """SQL condition true when *expr* starts with one of *prefixes* (exact, no LIKE wildcard)."""
    tests = [f"SUBSTRING({expr}, 1, {len(p)}) = {_lit(p)}" for p in prefixes]
    return "(" + " OR ".join(tests) + ")"


def _virtual_branch(source: dict) -> str:
    """Virtual attributes and relations of one source context, from its physical relations.

    The source's ``…_data`` and ``…_overrides`` are read directly, never its
    ``…_graph``: that one now includes its own virtual branch, so chaining would
    create view cycles between two contexts that reference each other.

    Kept: ``rdf:type``, ``rdfs:label``, the literal attributes of the
    referenced instances, and the relationships whose subject and object are
    both such instances (no dangling node). Reference classes have no local
    entity mapping in ``…_data``, so keeping ``rdf:type`` and ``rdfs:label``
    here lets Explorer search, ``…_entity_search``, and type filters find them.

    Every Explorer hop and rule scan re-reads this view, so the source is read
    once: the referenced instances are recognised by their IRI prefix
    (``instance_prefixes``, ``{instance_base}{segment}/``). Without prefixes
    (an import with no snapshot), the ``rdf:type`` of ``class_uris`` is joined.
    """
    data = source["data_fqn"]
    overrides = source["overrides_fqn"]
    for fqn in (data, overrides):
        validate_table_name(fqn)
        if not SAFE_SQL_IDENT.match(fqn):
            raise ValueError(f"Unsafe relation name: {fqn!r}")
    local = _merged_select([data], f"op = {_lit(OP_ADD)}", overrides)
    ns = source.get("data_ns") or ""
    structural = f"NOT IN ({_lit(_RDF_TYPE)}, {_lit(_RDFS_LABEL)})"
    literal = "NOT (g.object LIKE 'http://%' OR g.object LIKE 'https://%')"
    prefixes = source.get("instance_prefixes") or []
    if prefixes:
        return (
            f"SELECT g.subject, {_virtual_predicate('g', ns)} AS predicate, g.object FROM ("
            f"{local}) g WHERE {_prefix_match('g.subject', prefixes)} "
            f"AND (g.predicate = {_lit(_RDF_TYPE)} OR {literal} OR {_prefix_match('g.object', prefixes)})"
        )
    classes = ", ".join(_lit(uri) for uri in source["class_uris"])
    typed = (
        f"SELECT DISTINCT subject FROM ({local}) t0 "
        f"WHERE t0.predicate = {_lit(_RDF_TYPE)} AND t0.object IN ({classes})"
    )
    literals = (
        f"SELECT g.subject, {_virtual_predicate('g', ns)} AS predicate, g.object FROM ("
        f"{local}) g "
        f"LEFT SEMI JOIN ({typed}) t ON g.subject = t.subject "
        f"WHERE (g.predicate = {_lit(_RDF_TYPE)} OR {literal})"
    )
    relations = (
        f"SELECT r.subject, {_virtual_predicate('r', ns)} AS predicate, r.object FROM ("
        f"{local}) r "
        f"LEFT SEMI JOIN ({typed}) ts ON r.subject = ts.subject "
        f"LEFT SEMI JOIN ({typed}) tob ON r.object = tob.subject "
        f"WHERE r.predicate {structural}"
    )
    return f"{literals} UNION ALL {relations}"


def build_virtual_view_sql(virtual_fqn: str, sources: list) -> str:
    """``…_virtual``: the attributes and relations of the referenced entities.

    *sources* is ``[{"source", "data_fqn", "overrides_fqn", "class_uris",
    "instance_prefixes", "data_ns"}]``, one per source context. An empty list
    yields the placeholder. A view, so values stay live; nothing is copied.
    """
    validate_table_name(virtual_fqn)
    branches = [_virtual_branch(src) for src in sources if src.get("class_uris")]
    if not branches:
        return build_virtual_placeholder_sql(virtual_fqn, replace=True)
    return f"CREATE OR REPLACE VIEW {virtual_fqn} AS " + " UNION ALL ".join(branches)


def ensure_virtual_view(client: Any, virtual_fqn: str, sources: list) -> None:
    """Create or refresh ``…_virtual`` over *sources* (the placeholder if none)."""
    sql = build_virtual_view_sql(virtual_fqn, sources)
    logger.info(
        "Ensuring Delta virtual-entities view: %s (%d source context(s))",
        virtual_fqn,
        len(sources),
    )
    run_sql(client, sql)


def ensure_virtual_placeholder(client: Any, virtual_fqn: str) -> None:
    """Create ``…_virtual`` empty when it does not exist yet; keep it otherwise."""
    run_sql(client, build_virtual_placeholder_sql(virtual_fqn, replace=False))


def _served_select(data_fqn: str) -> str:
    """Rows of the ``…_served`` pivot: one per distinct mapped triple."""
    return (
        "SELECT DISTINCT g.subject, g.predicate, g.object, "
        "sha2(CAST(g.object AS STRING), 256) AS object_hash, "
        f"{_lit(SERVED_ORIGIN_ASSERTED)} AS origin "
        f"FROM {data_fqn} g"
    )


_SERVED_DDL = (
    "USING DELTA CLUSTER BY (predicate, subject) "
    "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
)

# Key of a served row: the Lakeflow synced-table primary key. ``object`` and
# ``origin`` follow from it, so a matched row never needs an UPDATE.
_SERVED_KEY = ("subject", "predicate", "object_hash")


def build_served_ctas_sql(data_fqn: str, served_fqn: str) -> str:
    """Spark SQL for the ``…_served`` pivot TABLE projected to Lakebase / Neo4j.

    The pivot holds this context's mapped triples (``…_data``) only: neither
    the ``…_overrides`` layer nor the ``…_virtual`` branch is pushed to the
    serving backend. Selected business rules are applied directly on the loaded
    serving backend in a subsequent Serve step.

    One row per distinct mapped triple, tagged ``origin = 'asserted'``.
    ``object_hash`` (SHA-256 of ``object``) gives a bounded primary-key
    component, since literals can be arbitrarily long. The table is a plain
    CDF-enabled Delta table (never a view) so a Lakeflow synced table can
    read it in snapshot or incremental mode.
    """
    validate_table_name(data_fqn)
    validate_table_name(served_fqn)
    return f"CREATE OR REPLACE TABLE {served_fqn} {_SERVED_DDL} AS {_served_select(data_fqn)}"


def build_served_merge_sqls(data_fqn: str, served_fqn: str) -> list[str]:
    """Spark SQL that updates the ``…_served`` pivot in place.

    The first statement creates an empty pivot with the CTAS schema when it is
    missing; the MERGE then inserts the new triples and deletes the vanished
    ones, leaving unchanged rows untouched. Its Change Data Feed therefore
    holds only the real changes, which an incremental (``triggered``) Lakeflow
    synced table applies without recopying the table.
    """
    validate_table_name(data_fqn)
    validate_table_name(served_fqn)
    on = " AND ".join(f"t.{c} <=> s.{c}" for c in _SERVED_KEY)
    return [
        f"CREATE TABLE IF NOT EXISTS {served_fqn} {_SERVED_DDL} "
        f"AS {_served_select(data_fqn)} WHERE 1 = 0",
        f"MERGE INTO {served_fqn} AS t USING ({_served_select(data_fqn)}) AS s "
        f"ON {on} WHEN NOT MATCHED THEN INSERT * "
        "WHEN NOT MATCHED BY SOURCE THEN DELETE",
    ]


def _lit(value: str) -> str:
    """Single-quoted SQL string literal."""
    return f"'{sql_escape(value)}'"


def _nullable_lit(value: str) -> str:
    return _lit(value) if value else "NULL"


def build_values_sql(batch: list[dict[str, str]]) -> str:
    """``VALUES`` rows for *batch* (subject, predicate, object)."""
    return ", ".join(
        f"({_lit(t.get('subject', '') or '')}, "
        f"{_lit(t.get('predicate', '') or '')}, "
        f"{_lit(t.get('object', '') or '')})"
        for t in batch
    )


def _values_source(batch: list[dict[str, str]]) -> str:
    return f"(VALUES {build_values_sql(batch)}) AS v(subject, predicate, object)"


def build_clear_derived_sql(overrides_fqn: str) -> str:
    """Delete every row a Build or purge may rewrite (anything not in ``DURABLE_ORIGINS``)."""
    validate_table_name(overrides_fqn)
    return (
        f"DELETE FROM {overrides_fqn} "
        f"WHERE COALESCE(origin, '') NOT IN ({_durable_origins_sql()})"
    )


def build_clear_origin_sql(
    overrides_fqn: str, origin: str, subject_prefix: str, member_predicate: str
) -> str:
    """Delete the rows of one cohort / community partition (subject-prefix shape)."""
    validate_table_name(overrides_fqn)
    prefix = sql_escape(subject_prefix)
    return (
        f"DELETE FROM {overrides_fqn} "
        f"WHERE origin = {_lit(origin)} "
        f"AND (subject LIKE '{prefix}%' "
        f"OR (predicate = {_lit(member_predicate)} AND object LIKE '{prefix}%'))"
    )


def build_restore_sql(overrides_fqn: str, batch: list[dict[str, str]]) -> str:
    """Delete the ``del`` rows of *batch*: the hidden triples become visible again."""
    validate_table_name(overrides_fqn)
    return (
        f"MERGE INTO {overrides_fqn} t USING {_values_source(batch)} "
        f"ON {_row_key_match('t', 'v')} AND t.op = {_lit(OP_DEL)} "
        "WHEN MATCHED THEN DELETE"
    )


def build_drop_user_adds_sql(overrides_fqn: str, batch: list[dict[str, str]]) -> str:
    """Delete the user ``add`` rows of *batch*."""
    validate_table_name(overrides_fqn)
    return (
        f"MERGE INTO {overrides_fqn} t USING {_values_source(batch)} "
        f"ON {_row_key_match('t', 'v')} AND t.op = {_lit(OP_ADD)} "
        f"AND t.origin = {_lit(ORIGIN_USER)} "
        "WHEN MATCHED THEN DELETE"
    )


def build_add_user_sql(
    overrides_fqn: str,
    graph_fqn: str,
    batch: list[dict[str, str]],
    *,
    author: str = "",
    change_id: str = "",
) -> str:
    """Insert user ``add`` rows for the triples of *batch* absent from the graph."""
    validate_table_name(overrides_fqn)
    validate_table_name(graph_fqn)
    return (
        f"INSERT INTO {overrides_fqn} ({OVERRIDE_COLUMNS}) "
        f"SELECT v.subject, v.predicate, v.object, {_lit(OP_ADD)}, "
        f"{_lit(ORIGIN_USER)}, {_nullable_lit(change_id)}, "
        f"{_nullable_lit(author)}, current_timestamp() "
        f"FROM {_values_source(batch)} "
        f"WHERE NOT EXISTS (SELECT 1 FROM {graph_fqn} g "
        f"WHERE {_row_key_match('g', 'v')})"
    )


def build_hide_sql(
    overrides_fqn: str,
    data_fqn: str,
    batch: list[dict[str, str]],
    *,
    author: str = "",
    change_id: str = "",
    origin: str = ORIGIN_USER,
) -> str:
    """Insert ``del`` rows for the triples of *batch* still visible without user adds.

    A triple only needs a ``del`` row when it comes from the mapped data or from a
    derived ``add`` row. A triple that exists solely as a user ``add`` row is
    removed by :func:`build_drop_user_adds_sql` and leaves no ``del`` behind.

    With ``origin='reasoning'`` (removal rules) a triple that has a user ``add``
    row is skipped instead: the user edit wins (decision D2).
    """
    validate_table_name(overrides_fqn)
    validate_table_name(data_fqn)
    validate_hide_origin(origin)
    user_add_guard = (
        ""
        if origin == ORIGIN_USER
        else (
            f"AND NOT EXISTS (SELECT 1 FROM {overrides_fqn} u "
            f"WHERE u.op = {_lit(OP_ADD)} AND u.origin = {_lit(ORIGIN_USER)} "
            f"AND {_row_key_match('u', 'v')}) "
        )
    )
    return (
        f"INSERT INTO {overrides_fqn} ({OVERRIDE_COLUMNS}) "
        f"SELECT v.subject, v.predicate, v.object, {_lit(OP_DEL)}, "
        f"{_lit(origin)}, {_nullable_lit(change_id)}, "
        f"{_nullable_lit(author)}, current_timestamp() "
        f"FROM {_values_source(batch)} "
        f"WHERE (EXISTS (SELECT 1 FROM {data_fqn} d WHERE {_row_key_match('d', 'v')}) "
        f"OR EXISTS (SELECT 1 FROM {overrides_fqn} a WHERE a.op = {_lit(OP_ADD)} "
        f"AND COALESCE(a.origin, '') <> {_lit(ORIGIN_USER)} "
        f"AND {_row_key_match('a', 'v')})) "
        f"AND NOT EXISTS (SELECT 1 FROM {overrides_fqn} x WHERE x.op = {_lit(OP_DEL)} "
        f"AND {_row_key_match('x', 'v')}) "
        f"{user_add_guard}"
    )


def build_hide_statements(
    overrides_fqn: str,
    data_fqn: str,
    batch: list[dict[str, str]],
    *,
    author: str = "",
    change_id: str = "",
    origin: str = ORIGIN_USER,
) -> list[str]:
    """Statements that hide *batch* for *origin*.

    A manual hide (``user``) also drops the user ``add`` rows of the batch. A removal
    rule (``reasoning``) never drops them (D2), so it issues the hide alone.
    """
    hide = build_hide_sql(
        overrides_fqn,
        data_fqn,
        batch,
        author=author,
        change_id=change_id,
        origin=origin,
    )
    if origin == ORIGIN_USER:
        return [hide, build_drop_user_adds_sql(overrides_fqn, batch)]
    return [hide]


def build_migrate_inferred_sql(
    overrides_fqn: str, inferred_fqn: str, origin_expr: str
) -> str:
    """Copy the legacy ``…_inferred`` rows into ``…_overrides`` as derived ``add`` rows."""
    validate_table_name(overrides_fqn)
    validate_table_name(inferred_fqn)
    return (
        f"INSERT INTO {overrides_fqn} ({OVERRIDE_COLUMNS}) "
        f"SELECT subject, predicate, object, {_lit(OP_ADD)}, {origin_expr}, "
        "NULL, NULL, current_timestamp() "
        f"FROM {inferred_fqn}"
    )


def build_truncate_sql(table_fqn: str) -> str:
    validate_table_name(table_fqn)
    return f"TRUNCATE TABLE {table_fqn}"


def materialize_from_view(client: Any, view_fqn: str, table_fqn: str) -> None:
    """Replace *table_fqn* with rows from *view_fqn*."""
    sql = build_ctas_sql(view_fqn, table_fqn)
    logger.info("Materializing Delta triple store: %s from %s", table_fqn, view_fqn)
    run_sql(client, sql)


def create_data_view(client: Any, view_fqn: str, data_fqn: str) -> None:
    """Replace *data_fqn* with a pass-through VIEW over *view_fqn*."""
    sql = build_data_view_sql(view_fqn, data_fqn)
    logger.info("Creating pass-through Delta view: %s over %s", data_fqn, view_fqn)
    run_sql(client, sql)


def drop_relation(client: Any, fqn: str, *, kind: str, strict: bool = False) -> None:
    """Drop *fqn* via ``DROP {TABLE,VIEW} IF EXISTS``.

    When *strict* is False (default, used by :func:`apply_data_relation` to
    clear a relation of the other kind whose usual state is absent), failures
    are logged and swallowed. When *strict* is True (used by Evolve arm
    cleanup), errors propagate so callers do not discard the cleanup manifest
    while temporary tables remain.
    """
    validate_table_name(fqn)
    statement = "TABLE" if kind == "table" else "VIEW"
    try:
        run_sql(client, f"DROP {statement} IF EXISTS {fqn}")
    except Exception as exc:  # noqa: BLE001
        if strict:
            raise
        logger.debug("DROP %s %s failed (may not exist): %s", statement, fqn, exc)


def apply_data_relation(
    client: Any, view_fqn: str, data_fqn: str, *, mode: str
) -> None:
    """Build the ``…_data`` relation for *mode* (``"table"`` or ``"view"``).

    Databricks will not let ``CREATE OR REPLACE TABLE`` overwrite a VIEW, nor
    the reverse, so switching a domain between the two modes needs the stale
    relation of the other kind dropped first. Doing it unconditionally keeps
    the two branches symmetric and costs one no-op statement.
    """
    if mode == "view":
        drop_relation(client, data_fqn, kind="table")
        create_data_view(client, view_fqn, data_fqn)
        return
    drop_relation(client, data_fqn, kind="view")
    materialize_from_view(client, view_fqn, data_fqn)


def relation_exists(client: Any, fqn: str) -> bool:
    """``True`` when *fqn* resolves in Unity Catalog (table or view)."""
    validate_table_name(fqn)
    try:
        client.execute_query(f"DESCRIBE DETAIL {fqn}")
    except Exception as exc:  # noqa: BLE001
        if is_view_not_table_error(exc):
            return True  # a view has no Delta detail, but it exists
        if is_missing_relation_error(exc):
            return False
        raise
    return True


def ensure_overrides_table(client: Any, table_fqn: str) -> bool:
    """Create the overrides TABLE if missing. Returns ``True`` when it was created."""
    existed = relation_exists(client, table_fqn)
    logger.info("Ensuring Delta overrides table: %s", table_fqn)
    run_sql(client, build_ensure_overrides_sql(table_fqn))
    return not existed


def ensure_graph_view(
    client: Any, graph_fqn: str, data_fqn: str, overrides_fqn: str, virtual_fqn: str
) -> None:
    """Create or refresh the effective-graph VIEW used for graph read queries."""
    sql = build_union_view_sql(graph_fqn, data_fqn, overrides_fqn, virtual_fqn)
    logger.info(
        "Ensuring Delta effective graph view: %s (data=%s, overrides=%s, virtual=%s)",
        graph_fqn,
        data_fqn,
        overrides_fqn,
        virtual_fqn,
    )
    run_sql(client, sql)


def materialize_served(
    client: Any, data_fqn: str, served_fqn: str, *, merge: bool = False
) -> None:
    """Refresh *served_fqn* with this context's mapped triples only.

    ``merge=False`` replaces the table (CTAS); ``merge=True`` MERGEs into it so
    its change feed lists only the changed rows. Overrides and virtual
    entities' data are excluded either way (see :func:`build_served_ctas_sql`).
    """
    logger.info(
        "Materializing served pivot: %s (data=%s, merge=%s)",
        served_fqn,
        data_fqn,
        merge,
    )
    if not merge:
        run_sql(client, build_served_ctas_sql(data_fqn, served_fqn))
        return
    for sql in build_served_merge_sqls(data_fqn, served_fqn):
        run_sql(client, sql)


def ensure_asserted_view(
    client: Any, asserted_fqn: str, data_fqn: str, overrides_fqn: str, virtual_fqn: str
) -> None:
    """Create or refresh the asserted VIEW (mapped + virtual + user overrides, no derived)."""
    sql = build_asserted_view_sql(asserted_fqn, data_fqn, overrides_fqn, virtual_fqn)
    logger.info(
        "Ensuring Delta asserted view: %s (data=%s, overrides=%s, virtual=%s)",
        asserted_fqn,
        data_fqn,
        overrides_fqn,
        virtual_fqn,
    )
    run_sql(client, sql)


def migrate_inferred(
    client: Any, overrides_fqn: str, inferred_fqn: str, origin_expr: str
) -> bool:
    """Copy the legacy ``…_inferred`` rows into the freshly created overrides table.

    Returns ``True`` when a legacy table was found and copied. The legacy table
    is left untouched so a rollback to the previous version still finds its data.
    """
    if not inferred_fqn or not relation_exists(client, inferred_fqn):
        return False
    logger.info("Migrating legacy inferred rows: %s -> %s", inferred_fqn, overrides_fqn)
    run_sql(
        client, build_migrate_inferred_sql(overrides_fqn, inferred_fqn, origin_expr)
    )
    return True


def clear_derived(client: Any, overrides_fqn: str) -> None:
    """Delete the derived rows of *overrides_fqn*, keeping every ``user`` row.

    Best-effort like :func:`truncate_table`: the table may not exist on a first
    build, which is not an error.
    """
    try:
        run_sql(client, build_clear_derived_sql(overrides_fqn))
    except Exception as exc:  # noqa: BLE001
        logger.debug(
            "clear_derived %s failed (may not exist yet): %s", overrides_fqn, exc
        )


def truncate_table(client: Any, table_fqn: str) -> None:
    """Clear all rows from *table_fqn* (best-effort)."""
    try:
        run_sql(client, build_truncate_sql(table_fqn))
    except Exception as exc:  # noqa: BLE001
        logger.debug("truncate_table %s failed (may not exist yet): %s", table_fqn, exc)


def optimize_table(client: Any, table_fqn: str) -> None:
    validate_table_name(table_fqn)
    logger.info("Optimizing Delta table: %s", table_fqn)
    run_sql(client, f"OPTIMIZE {table_fqn}")


def count_triples(client: Any, relation_fqn: str) -> int:
    """Return ``COUNT(*)`` of *relation_fqn*.

    Raises :class:`InfrastructureError` when the count cannot run. A failed
    count must never read as an empty graph: builds that lost the warehouse
    connection mid-count were reported as "no triples generated (check your
    mappings)", which sent users debugging mappings that were fine.
    """
    validate_table_name(relation_fqn)
    try:
        rows = client.execute_query(f"SELECT COUNT(*) AS cnt FROM {relation_fqn}")
    except OntoBricksError:
        raise
    except Exception as exc:  # noqa: BLE001 — re-raised with the relation named
        raise InfrastructureError(
            f"Could not count the triples in {relation_fqn}: {exc}"
        ) from exc
    raw = rows[0].get("cnt") if rows else None
    if raw is None:
        raise InfrastructureError(
            f"Could not count the triples in {relation_fqn}: "
            "COUNT(*) returned no row"
        )
    return int(raw)
