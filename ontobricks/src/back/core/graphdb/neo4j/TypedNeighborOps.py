"""Neo4j one-hop neighbours with their edge shape, used by the Explorer per-type cap."""

from back.core.graphdb.neo4j.Connection import Connection
from back.core.graphdb.neo4j.SchemaMap import SchemaMap
from back.core.graphdb.neo4j.WriteOps import sanitise_label

_SCHEMA_LABEL = "__GraphSchema"


class TypedNeighborOps:
    def __init__(self, connection: Connection) -> None:
        self._conn = connection
        self._schema = SchemaMap(connection)

    def expand_typed_neighbors(
        self, table_name: str, entity_uris: set[str]
    ) -> list[dict[str, str]]:
        if not entity_uris:
            return []
        label = sanitise_label(table_name)
        maps = self._schema.load(label)
        rows = self._conn.run(
            f"MATCH (n:`{label}`)-[r]-(m:`{label}`) "
            f"WHERE n.uri IN $seeds AND n <> m "
            f"WITH n, r, m, [x IN labels(m) WHERE x <> $marker AND x <> $schema] AS classes "
            f"WHERE size(classes) > 0 "
            f"RETURN DISTINCT n.uri AS seed, type(r) AS reltype, "
            f"startNode(r) = n AS outgoing, m.uri AS entity, classes",
            seeds=list(entity_uris),
            marker=label,
            schema=_SCHEMA_LABEL,
        )
        edges = []
        for r in rows or []:
            # Same rule as the SQL backends: a multi-typed node counts under its smallest type.
            types = sorted(maps["label_map"].get(c) or c for c in r["classes"])
            edges.append(
                {
                    "seed": r["seed"],
                    "predicate": maps["reltype_map"].get(r["reltype"], r["reltype"]),
                    "direction": "out" if r["outgoing"] else "in",
                    "entity": r["entity"],
                    "entity_type": types[0],
                }
            )
        return edges
