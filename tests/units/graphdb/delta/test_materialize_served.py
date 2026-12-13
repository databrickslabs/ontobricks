"""SQL shape of the ``…_served`` pivot table."""

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.delta.materialize import (
    build_served_ctas_sql,
    materialize_served,
)

pytestmark = pytest.mark.unit

D = "c.s.dom_V1_data"
S = "c.s.dom_V1_served"


class TestBuildServedCtasSql:
    def test_creates_clustered_cdf_delta_table(self):
        sql = build_served_ctas_sql(D, S)
        assert sql.startswith(f"CREATE OR REPLACE TABLE {S} USING DELTA ")
        assert "CLUSTER BY (predicate, subject)" in sql
        assert "'delta.enableChangeDataFeed' = 'true'" in sql

    def test_columns(self):
        sql = build_served_ctas_sql(D, S)
        assert "sha2(CAST(g.object AS STRING), 256) AS object_hash" in sql
        assert "'asserted' AS origin" in sql

    def test_reads_mapped_data_only_without_overrides(self):
        sql = build_served_ctas_sql(D, S)
        assert f"FROM {D}" in sql
        assert "_overrides" not in sql
        assert "LEFT ANTI JOIN" not in sql
        assert "'derived'" not in sql

    def test_never_reads_the_virtual_branch(self):
        sql = build_served_ctas_sql(D, S)
        assert "_virtual" not in sql
        assert "_graph" not in sql
        assert "_asserted" not in sql

    @pytest.mark.parametrize("bad", ["", "  "])
    def test_rejects_empty_names(self, bad):
        with pytest.raises(ValidationError):
            build_served_ctas_sql(bad, S)
        with pytest.raises(ValidationError):
            build_served_ctas_sql(D, bad)


def test_materialize_served_runs_the_ctas():
    client = MagicMock()
    materialize_served(client, D, S)
    client.execute_statement.assert_called_once_with(build_served_ctas_sql(D, S))
