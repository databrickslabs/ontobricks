"""SQL shape of the ``…_served`` pivot table."""

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.errors import ValidationError
from back.core.graphdb.delta.materialize import (
    build_served_ctas_sql,
    materialize_served,
)

pytestmark = pytest.mark.unit

G = "c.s.dom_V1_graph"
A = "c.s.dom_V1_asserted"
S = "c.s.dom_V1_served"


class TestBuildServedCtasSql:
    def test_creates_clustered_cdf_delta_table(self):
        sql = build_served_ctas_sql(G, A, S)
        assert sql.startswith(f"CREATE OR REPLACE TABLE {S} USING DELTA ")
        assert "CLUSTER BY (predicate, subject)" in sql
        assert "'delta.enableChangeDataFeed' = 'true'" in sql

    def test_columns(self):
        sql = build_served_ctas_sql(G, A, S)
        assert "sha2(CAST(g.object AS STRING), 256) AS object_hash" in sql
        assert "AS origin" in sql

    def test_effective_graph_is_the_source_and_deduplicated(self):
        sql = build_served_ctas_sql(G, A, S)
        assert f"SELECT DISTINCT subject, predicate, object FROM {G}" in sql
        assert f"SELECT DISTINCT subject, predicate, object FROM {A}" in sql

    def test_asserted_wins_derived_is_the_remainder(self):
        sql = build_served_ctas_sql(G, A, S)
        assert (
            "CASE WHEN a.subject IS NULL THEN 'derived' ELSE 'asserted' END" in sql
        )
        # LEFT join: every effective triple is kept exactly once.
        assert "LEFT JOIN" in sql
        assert (
            "g.subject = a.subject AND g.predicate = a.predicate "
            "AND g.object = a.object" in sql
        )

    @pytest.mark.parametrize("bad", ["", "  "])
    def test_rejects_empty_names(self, bad):
        with pytest.raises(ValidationError):
            build_served_ctas_sql(bad, A, S)
        with pytest.raises(ValidationError):
            build_served_ctas_sql(G, bad, S)
        with pytest.raises(ValidationError):
            build_served_ctas_sql(G, A, bad)


def test_materialize_served_runs_the_ctas():
    client = MagicMock()
    materialize_served(client, G, A, S)
    client.execute_statement.assert_called_once_with(build_served_ctas_sql(G, A, S))
