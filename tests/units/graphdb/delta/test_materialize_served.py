"""SQL shape of the ``…_served`` pivot table."""

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.delta.materialize import (
    build_served_ctas_sql,
    materialize_served,
)
from back.core.graphdb.overrides import ORIGIN_USER

pytestmark = pytest.mark.unit

D = "c.s.dom_V1_data"
O = "c.s.dom_V1_overrides"
S = "c.s.dom_V1_served"


class TestBuildServedCtasSql:
    def test_creates_clustered_cdf_delta_table(self):
        sql = build_served_ctas_sql(D, O, S)
        assert sql.startswith(f"CREATE OR REPLACE TABLE {S} USING DELTA ")
        assert "CLUSTER BY (predicate, subject)" in sql
        assert "'delta.enableChangeDataFeed' = 'true'" in sql

    def test_columns(self):
        sql = build_served_ctas_sql(D, O, S)
        assert "sha2(CAST(g.object AS STRING), 256) AS object_hash" in sql
        assert "AS origin" in sql

    def test_reads_this_contexts_data_and_overrides_only(self):
        sql = build_served_ctas_sql(D, O, S)
        assert f"FROM {D}" in sql
        assert f"FROM {O}" in sql

    def test_never_reads_the_virtual_branch(self):
        # Virtual entities' attributes and relations stay in their source
        # context: neither the virtual view nor the views that include it.
        sql = build_served_ctas_sql(D, O, S)
        assert "_virtual" not in sql
        assert "_graph" not in sql
        assert "_asserted" not in sql

    def test_asserted_side_keeps_only_user_adds(self):
        sql = build_served_ctas_sql(D, O, S)
        assert f"origin = '{ORIGIN_USER}'" in sql

    def test_asserted_wins_derived_is_the_remainder(self):
        sql = build_served_ctas_sql(D, O, S)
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
            build_served_ctas_sql(bad, O, S)
        with pytest.raises(ValidationError):
            build_served_ctas_sql(D, bad, S)
        with pytest.raises(ValidationError):
            build_served_ctas_sql(D, O, bad)


def test_materialize_served_runs_the_ctas():
    client = MagicMock()
    materialize_served(client, D, O, S)
    client.execute_statement.assert_called_once_with(build_served_ctas_sql(D, O, S))
