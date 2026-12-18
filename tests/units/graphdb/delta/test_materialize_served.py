"""SQL shape of the ``…_served`` pivot table."""

from unittest.mock import MagicMock

import pytest

from back.core.errors import ValidationError
from back.core.graphdb.delta.materialize import (
    build_served_ctas_sql,
    build_served_merge_sqls,
    materialize_served,
)
from back.core.graphdb.lakebase._companion_ddl import LAKEFLOW_SYNC_PRIMARY_KEY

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


class TestBuildServedMergeSqls:
    def test_creates_an_empty_pivot_with_the_ctas_schema_when_missing(self):
        create, _ = build_served_merge_sqls(D, S)
        assert create.startswith(f"CREATE TABLE IF NOT EXISTS {S} USING DELTA ")
        assert "'delta.enableChangeDataFeed' = 'true'" in create
        assert create.endswith("WHERE 1 = 0")
        assert "'asserted' AS origin" in create

    def test_merge_keys_on_the_synced_table_primary_key(self):
        _, merge = build_served_merge_sqls(D, S)
        on = merge[merge.index(" ON ") + 4 : merge.index(" WHEN ")]
        assert on == " AND ".join(f"t.{c} <=> s.{c}" for c in LAKEFLOW_SYNC_PRIMARY_KEY)

    def test_merge_inserts_new_and_deletes_vanished_triples_only(self):
        _, merge = build_served_merge_sqls(D, S)
        assert merge.startswith(f"MERGE INTO {S} AS t USING (SELECT DISTINCT ")
        assert "WHEN NOT MATCHED THEN INSERT *" in merge
        assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in merge
        assert "WHEN MATCHED" not in merge

    def test_merge_reads_mapped_data_only(self):
        _, merge = build_served_merge_sqls(D, S)
        assert f"FROM {D} g" in merge
        assert "_overrides" not in merge and "_virtual" not in merge

    def test_rejects_empty_names(self):
        with pytest.raises(ValidationError):
            build_served_merge_sqls("", S)


def test_materialize_served_with_merge_runs_create_then_merge():
    client = MagicMock()
    materialize_served(client, D, S, merge=True)
    sent = [c.args[0] for c in client.execute_statement.call_args_list]
    assert sent == build_served_merge_sqls(D, S)
