"""Shared adjacency / typed-neighbor SQL for Lakehouse (Spark) and Lakebase (Postgres)."""

from __future__ import annotations

from typing import Any, Callable, Literal

from back.core.graphdb.constants import RDF_TYPE, RDFS_LABEL

SqlFlavor = Literal["spark", "postgres"]
Escape = Callable[[str], str]

__all__ = [
    "Escape",
    "SqlFlavor",
    "entity_cap_ctes",
    "expand_and_fetch_sql",
    "expand_entity_neighbors_sql",
    "expand_payload_from_rows",
    "inline_adjacency_sql",
    "seeded_bfs_sql",
    "typed_in_select",
    "typed_neighbors_page_sql",
    "typed_out_select",
]


def _scope_clause(scope: str) -> str:
    return f" AND ({scope})" if scope else ""


def typed_out_select(spo: str, scope: str = "") -> str:
    """Edges to a typed node; *scope* is an extra condition on the triple alias ``t``."""
    return (
        f"SELECT DISTINCT t.subject AS src, t.predicate, t.object AS dst "
        f"FROM {spo} t "
        f"INNER JOIN {spo} typed "
        f"ON typed.subject = t.object AND typed.predicate = '{RDF_TYPE}' "
        f"WHERE t.object LIKE 'http%' "
        f"AND t.predicate != '{RDF_TYPE}' "
        f"AND t.predicate != '{RDFS_LABEL}'"
        f"{_scope_clause(scope)}"
    )


def typed_in_select(spo: str, scope: str = "") -> str:
    """Edges from a typed node; *scope* is an extra condition on the triple alias ``t``."""
    return (
        f"SELECT DISTINCT t.object AS dst, t.predicate, t.subject AS src "
        f"FROM {spo} t "
        f"INNER JOIN {spo} typed "
        f"ON typed.subject = t.subject AND typed.predicate = '{RDF_TYPE}' "
        f"WHERE t.object LIKE 'http%' "
        f"AND t.predicate != '{RDF_TYPE}' "
        f"AND t.predicate != '{RDFS_LABEL}'"
        f"{_scope_clause(scope)}"
    )


def expand_entity_neighbors_sql(
    adj_out: str, adj_in: str, uris: list[str], escape: Escape
) -> str:
    if not uris:
        raise ValueError("At least one URI is required")
    in_clause = ", ".join(f"'{escape(u)}'" for u in uris)
    return (
        f"SELECT DISTINCT entity FROM ("
        f"SELECT dst AS entity FROM {adj_out} WHERE src IN ({in_clause}) "
        f"UNION ALL "
        f"SELECT src AS entity FROM {adj_in} WHERE dst IN ({in_clause})"
        f") n"
    )


def _anti_join(flavor: SqlFlavor, level: int) -> str:
    visited = f"visited_{level}"
    if flavor == "spark":
        return (
            f"LEFT ANTI JOIN {visited} "
            f"ON {visited}.entity = candidate.entity"
        )
    return (
        f"WHERE NOT EXISTS ("
        f"SELECT 1 FROM {visited} v WHERE v.entity = candidate.entity)"
    )


def seeded_bfs_sql(
    *,
    flavor: SqlFlavor,
    adj_out: str,
    adj_in: str,
    seed_sql: str,
    depth: int,
) -> str:
    """Leveled BFS over the adjacency tables, seeded from *seed_sql*.

    *seed_sql* must be a ``SELECT`` returning exactly one column (typically
    :func:`back.core.graphdb.entity_search.entity_search_seed_sql`'s output)
    — the CTE column list below renames it to ``entity`` positionally, the
    same trick :func:`expand_and_fetch_sql` uses for its ``VALUES`` seed.

    Mirrors :func:`expand_and_fetch_sql`'s per-level CTE/anti-join shape but
    returns every discovered ``(entity, min_lvl)`` pair instead of joining a
    payload relation — the contract
    :meth:`~back.core.graphdb.interfaces.GraphBackend.GraphBackend.bfs_traversal`
    callers expect. Unbounded by design: MCP find has no entity/triple caps
    today (only output-triple pagination happens after this query), and this
    function must not introduce a new limit that changes result sets.
    """
    depth = max(0, int(depth))
    ctes = [f"level_0(entity) AS ({seed_sql})"]
    for level in range(1, depth + 1):
        previous = f"level_{level - 1}"
        visited_union = " UNION ALL ".join(
            f"SELECT entity FROM level_{prior}" for prior in range(level)
        )
        anti = _anti_join(flavor, level)
        ctes.extend(
            [
                f"visited_{level} AS ({visited_union})",
                (
                    f"level_{level}_candidates AS ("
                    f"SELECT t.dst AS entity FROM {adj_out} t "
                    f"JOIN {previous} frontier ON t.src = frontier.entity "
                    f"UNION ALL "
                    f"SELECT t.src AS entity FROM {adj_in} t "
                    f"JOIN {previous} frontier ON t.dst = frontier.entity)"
                ),
                (
                    f"level_{level} AS ("
                    f"SELECT DISTINCT candidate.entity "
                    f"FROM level_{level}_candidates candidate "
                    f"{anti})"
                ),
            ]
        )
    levels = " UNION ALL ".join(
        f"SELECT entity, {level} AS lvl FROM level_{level}"
        for level in range(depth + 1)
    )
    return (
        "WITH "
        + ", ".join(ctes)
        + " "
        + f"SELECT entity, MIN(lvl) AS min_lvl FROM ({levels}) all_levels "
        + "GROUP BY entity"
    )


def entity_cap_ctes(depth: int, max_entities: int) -> list[str]:
    """Keep closer BFS hops when the entity cap truncates the subgraph.

    An unordered ``LIMIT`` on the union of all levels can drop the seeds and
    keep only hop-2 Interaction subjects whose linking triples (and the
    Contract/Agent they hang off) never made the cut — Explorer then paints
    a cloud of unlinked Interaction nodes.

    ``entities`` re-applies ``ORDER BY lvl, entity``: a ``LIMIT`` on the probe
    CTE alone leaves the surviving rows to the engine, which could drop a seed
    instead of the extra probe row. Each ``level_<n>`` CTE is itself capped at
    *max_entities* without an ``ORDER BY``, so when a single level has more
    entities than the cap, which of them survive is unspecified.
    """
    depth = max(0, int(depth))
    max_entities = max(1, int(max_entities))
    levels = " UNION ALL ".join(
        f"SELECT entity, {level} AS lvl FROM level_{level}"
        for level in range(depth + 1)
    )
    return [
        (
            "ranked_entities AS ("
            f"SELECT entity, MIN(lvl) AS lvl FROM ({levels}) discovered "
            f"GROUP BY entity)"
        ),
        (
            "entity_probe AS ("
            f"SELECT entity, lvl FROM ranked_entities "
            f"ORDER BY lvl, entity LIMIT {max_entities + 1})"
        ),
        (
            "entities AS ("
            f"SELECT entity FROM entity_probe "
            f"ORDER BY lvl, entity LIMIT {max_entities})"
        ),
        (
            "entity_stats AS ("
            "SELECT COUNT(*) AS _ob_expanded_count FROM entity_probe)"
        ),
    ]


def expand_and_fetch_sql(
    *,
    flavor: SqlFlavor,
    adj_out: str,
    adj_in: str,
    spo: str,
    props: str | None = None,
    selected_uris: list[str],
    depth: int,
    max_entities: int,
    max_triples: int,
    escape: Escape,
    per_type_cap: int = 0,
) -> str:
    """With *per_type_cap*, also returns one ``type_counts`` row per capped group."""
    if not selected_uris:
        raise ValueError("At least one selected URI is required")
    depth = max(0, int(depth))
    max_entities = max(1, int(max_entities))
    max_triples = max(1, int(max_triples))
    cap = max(0, int(per_type_cap or 0))
    payload_relation = props or spo
    if depth == 0:
        seeds = list(dict.fromkeys(selected_uris))[:max_entities]
        in_clause = ", ".join(f"'{escape(uri)}'" for uri in seeds)
        return (
            f"SELECT subject, predicate, object, "
            f"{len(seeds)} AS _ob_expanded_count "
            f"FROM {payload_relation} "
            f"WHERE subject IN ({in_clause}) "
            f"LIMIT {max_triples + 1}"
        )

    seed_values = ", ".join(
        f"('{escape(uri)}')" for uri in dict.fromkeys(selected_uris)
    )
    ctes = [f"level_0(entity) AS (VALUES {seed_values})"]
    for level in range(1, depth + 1):
        previous = f"level_{level - 1}"
        visited_union = " UNION ALL ".join(
            f"SELECT entity FROM level_{prior}" for prior in range(level)
        )
        anti = _anti_join(flavor, level)
        ctes.extend(
            [
                f"visited_{level} AS ({visited_union})",
                (
                    _capped_candidates(adj_out, adj_in, spo, level, cap)
                    if cap
                    else f"level_{level}_candidates AS ("
                    f"SELECT t.dst AS entity FROM {adj_out} t "
                    f"JOIN {previous} frontier ON t.src = frontier.entity "
                    f"UNION ALL "
                    f"SELECT t.src AS entity FROM {adj_in} t "
                    f"JOIN {previous} frontier ON t.dst = frontier.entity)"
                ),
                (
                    f"level_{level} AS ("
                    f"SELECT DISTINCT candidate.entity "
                    f"FROM level_{level}_candidates candidate "
                    f"{anti} "
                    f"LIMIT {max_entities})"
                ),
            ]
        )
    ctes.extend(entity_cap_ctes(depth, max_entities))
    hint = "/*+ BROADCAST(entities) */ " if flavor == "spark" else ""
    payload = (
        f"SELECT {hint}triples.subject, triples.predicate, triples.object, "
        + "stats._ob_expanded_count "
        + f"FROM {payload_relation} triples "
        + "JOIN entities ON entities.entity = triples.subject "
        + "CROSS JOIN entity_stats stats "
        + f"LIMIT {max_triples + 1}"
    )
    if not cap:
        return "WITH " + ", ".join(ctes) + " " + payload
    ctes.append(_type_counts_cte(depth, cap))
    return (
        "WITH "
        + ", ".join(ctes)
        + " SELECT p.*, NULL AS _ob_tc_type, NULL AS _ob_tc_direction, NULL AS _ob_tc_count "
        + f"FROM ({payload}) p UNION ALL "
        + "SELECT tc.seed, tc.predicate, NULL, stats._ob_expanded_count, "
        + "tc.target_type, tc.direction, tc._ob_type_count "
        + "FROM type_counts tc CROSS JOIN entity_stats stats"
    )


def _capped_candidates(adj_out: str, adj_in: str, spo: str, level: int, cap: int) -> str:
    # Rank before the visited anti-join so the ranks match typed_neighbors_page_sql
    # offsets. A neighbour with several types is grouped under its smallest type.
    previous = f"level_{level - 1}"
    partition = "PARTITION BY seed, target_type, predicate, direction"
    return (
        f"level_{level}_typed AS ("
        f"SELECT e.seed, e.predicate, e.direction, e.entity, MIN(ty.object) AS target_type "
        f"FROM (SELECT frontier.entity AS seed, t.predicate, 'out' AS direction, "
        f"t.dst AS entity FROM {adj_out} t JOIN {previous} frontier ON t.src = frontier.entity "
        f"UNION ALL SELECT frontier.entity AS seed, t.predicate, 'in' AS direction, "
        f"t.src AS entity FROM {adj_in} t JOIN {previous} frontier ON t.dst = frontier.entity) e "
        f"JOIN {spo} ty ON ty.subject = e.entity AND ty.predicate = '{RDF_TYPE}' "
        f"GROUP BY e.seed, e.predicate, e.direction, e.entity), "
        f"level_{level}_ranked AS ("
        f"SELECT *, ROW_NUMBER() OVER ({partition} ORDER BY entity) AS _ob_rn, "
        f"COUNT(*) OVER ({partition}) AS _ob_type_count FROM level_{level}_typed), "
        f"level_{level}_candidates AS ("
        f"SELECT entity FROM level_{level}_ranked WHERE _ob_rn <= {cap})"
    )


def _type_counts_cte(depth: int, cap: int) -> str:
    # Every hop-1 group, plus deeper groups the cap cut, for seeds that are kept.
    ranked = " UNION ALL ".join(
        f"SELECT seed, target_type, predicate, direction, _ob_type_count, _ob_rn, "
        f"{level} AS lvl FROM level_{level}_ranked"
        for level in range(1, depth + 1)
    )
    return (
        "type_counts AS (SELECT r.seed, r.target_type, r.predicate, r.direction, "
        f"r._ob_type_count FROM ({ranked}) r "
        "JOIN entities ON entities.entity = r.seed "
        f"WHERE r._ob_rn = 1 AND (r.lvl = 1 OR r._ob_type_count > {cap}))"
    )


def inline_adjacency_sql(sql: str, relation: str, depth: int) -> str:
    """Prefix *sql* with ``adj_out`` / ``adj_in`` CTEs read from the SPO *relation*."""
    if depth == 0:
        return sql
    return (
        f"WITH adj_out AS ({typed_out_select(relation)}), "
        f"adj_in AS ({typed_in_select(relation)}), " + sql.removeprefix("WITH ")
    )


def expand_payload_from_rows(
    rows: list[dict[str, Any]],
    *,
    selected_uris: list[str],
    max_entities: int,
    max_triples: int,
    per_type_cap: int = 0,
) -> dict[str, Any]:
    triples = [r for r in rows if r.get("_ob_tc_count") is None]
    discovered_count = (
        int(rows[0].get("_ob_expanded_count") or 0)
        if rows
        else min(len(set(selected_uris)), max_entities)
    )
    payload: dict[str, Any] = {
        "results": [
            {
                "subject": row.get("subject", ""),
                "predicate": row.get("predicate", ""),
                "object": row.get("object", ""),
            }
            for row in triples[:max_triples]
        ],
        "count": min(len(triples), max_triples),
        "expanded_count": min(discovered_count, max_entities),
        "capped": discovered_count > max_entities or len(triples) > max_triples,
        "timeout_capped": False,
    }
    if per_type_cap:
        payload["per_type_cap"] = per_type_cap
        payload["type_counts"] = [
            {
                "seed": r["subject"],
                "entity_type": r["_ob_tc_type"],
                "predicate": r["predicate"],
                "direction": r["_ob_tc_direction"],
                "count": int(r["_ob_tc_count"]),
            }
            for r in rows
            if r.get("_ob_tc_count") is not None
        ]
    return payload


def typed_neighbors_page_sql(
    *,
    adj_out: str,
    adj_in: str,
    spo: str,
    seed_uri: str,
    entity_type: str,
    predicate: str,
    direction: str,
    offset: int,
    limit: int,
    escape: Escape,
) -> str:
    """One page of a seed's neighbours of one type, in the per-type cap order."""
    table, near, far = (adj_out, "src", "dst") if direction == "out" else (adj_in, "dst", "src")
    return (
        f"WITH typed AS (SELECT t.{far} AS entity FROM {table} t "
        f"JOIN {spo} ty ON ty.subject = t.{far} AND ty.predicate = '{RDF_TYPE}' "
        f"WHERE t.{near} = '{escape(seed_uri)}' AND t.predicate = '{escape(predicate)}' "
        f"GROUP BY t.{far} HAVING MIN(ty.object) = '{escape(entity_type)}') "
        "SELECT entity, COUNT(*) OVER () AS _ob_total FROM typed "
        f"ORDER BY entity LIMIT {int(limit)} OFFSET {int(offset)}"
    )
