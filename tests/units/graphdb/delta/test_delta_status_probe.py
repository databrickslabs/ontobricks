"""Lakehouse status probes must not scan pass-through graph views."""

from unittest.mock import MagicMock

from back.core.graphdb.delta.MaterializedStore import MaterializedStore

GRAPH = "cat.sch.triplestore_mydomain_V1_graph"
SEARCH = "cat.sch.triplestore_mydomain_V1_entity_search"
DATA = "cat.sch.triplestore_mydomain_V1_data"
# On 0.10.0 the ...data relation is asserted-only and is counted from the
# asserted companion (see entity_search.is_asserted_only_relation).
ASSERTED_PROPS = "cat.sch.triplestore_mydomain_V1_asserted_props"


def _domain():
    d = MagicMock()
    d.info = {"name": "MyDomain"}
    d.current_version = 1
    d.delta = {"catalog": "cat", "schema": "sch"}
    return d


def _sqls(client):
    return [call.args[0] for call in client.execute_query.call_args_list]


class TestDeltaTableExistsUsesCatalog:
    def test_graph_existence_describes_entity_search_not_the_view(self):
        client = MagicMock()
        client.execute_query.return_value = [{"format": "delta"}]
        store = MaterializedStore(client, domain=_domain())

        assert store.table_exists(GRAPH) is True
        sqls = _sqls(client)
        assert sqls == [f"DESCRIBE DETAIL {SEARCH}"]
        assert not any(GRAPH in sql for sql in sqls)
        assert not any("SELECT 1" in sql for sql in sqls)
        assert not any("COUNT(" in sql for sql in sqls)

    def test_missing_relation_is_false(self):
        client = MagicMock()
        client.execute_query.side_effect = RuntimeError(
            "TABLE_OR_VIEW_NOT_FOUND: graph"
        )
        store = MaterializedStore(client, domain=_domain())

        assert store.table_exists("cat.sch.missing_graph") is False


_VIEW_ERROR = (
    f"[EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE] 'DESCRIBE DETAIL' expects a table "
    f"but {DATA} is a view. SQLSTATE: 42809"
)


class TestZeroCopyDataView:
    """Zero-copy materialization makes ``…_data`` a VIEW, which DESCRIBE DETAIL rejects."""

    def test_data_view_exists(self):
        client = MagicMock()
        client.execute_query.side_effect = RuntimeError(_VIEW_ERROR)
        store = MaterializedStore(client, domain=_domain())

        assert store.table_exists(DATA) is True

    def test_data_view_exists_when_sea_hides_marker_in_detail(self):
        from back.core.errors import InfrastructureError
        from back.core.graphdb.delta.health import probe_table_status

        sea_view_error = InfrastructureError(
            "Databricks SQL statement failed",
            detail=(
                '{"error_code":"BAD_REQUEST","message":'
                f'"{_VIEW_ERROR}"}}'
            ),
        )

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                raise sea_view_error
            if sql == f"SELECT 1 FROM {DATA} LIMIT 1":
                return [{"1": 1}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client = MagicMock()
        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        assert store.table_exists(DATA) is True
        probed = probe_table_status(store, DATA)
        assert probed["exists"] is True
        assert probed["has_data"] is True
        assert probed["error"] is None

    def test_data_view_status_counts_props_and_never_counts_the_view(self):
        """Regression #250: views-only ``…_data`` status showed ``Triples: 1``."""
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                raise RuntimeError(_VIEW_ERROR)
            if sql == f"SELECT COUNT(*) AS cnt FROM {ASSERTED_PROPS}":
                return [{"cnt": 881669}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(DATA)
        assert status["count"] == 881669
        assert status["count_kind"] == "exact"
        assert status["has_data"] is True
        assert status.get("format") is None
        assert not any(f"FROM {DATA}" in sql for sql in _sqls(client))

    def test_data_view_status_without_props_is_exists_only(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                raise RuntimeError(_VIEW_ERROR)
            if "_props" in sql:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: props")
            if sql == f"SELECT 1 FROM {DATA} LIMIT 1":
                return [{"1": 1}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(DATA)
        assert status["count"] == 0  # never the old ``1`` sentinel
        assert status["count_kind"] == "exists_only"
        assert status["has_data"] is True

    def test_count_failure_degrades_to_exists_only_and_does_not_raise(self):
        """A timeout / I/O error on ``COUNT(*)`` must not escape ``get_status``.

        Regression guard from the #250 PR review (#288): the count lookup is
        wrapped so a status probe degrades instead of failing the page.
        """
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                raise RuntimeError(_VIEW_ERROR)
            if sql == f"SELECT COUNT(*) AS cnt FROM {ASSERTED_PROPS}":
                raise RuntimeError("TIMEOUT: statement exceeded 600s")
            if sql == f"SELECT 1 FROM {DATA} LIMIT 1":
                return [{"1": 1}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(DATA)
        assert status["count"] == 0
        assert status["count_kind"] == "exists_only"
        assert status["has_data"] is True

    def test_empty_relation_status_is_empty(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                raise RuntimeError(_VIEW_ERROR)
            if sql == f"SELECT COUNT(*) AS cnt FROM {ASSERTED_PROPS}":
                return [{"cnt": 0}]
            if sql == f"SELECT 1 FROM {DATA} LIMIT 1":
                return []
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(DATA)
        assert status["count"] == 0
        assert status["count_kind"] == "empty"
        assert status["has_data"] is False


class TestDeltaGetStatusAvoidsFullCount:
    def test_data_table_status_counts_props_not_the_table(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {DATA}":
                return [
                    {
                        "format": "delta",
                        "lastModified": "2026-10-15",
                        "path": "s3://x",
                    }
                ]
            if sql == f"SELECT COUNT(*) AS cnt FROM {ASSERTED_PROPS}":
                return [{"cnt": 42}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(DATA)
        assert status["count"] == 42
        assert status["count_kind"] == "exact"
        assert not any(f"FROM {DATA}" in sql for sql in _sqls(client))

    def test_graph_status_counts_props_and_never_touches_the_view(self):
        client = MagicMock()
        client.sql = None
        props = "cat.sch.triplestore_mydomain_V1_props"

        def _query(sql):
            if GRAPH in sql:
                raise RuntimeError("CLOUD_IO_INVALID_ARGUMENT: graph view")
            if sql == f"DESCRIBE DETAIL {SEARCH}":
                return [{"format": "delta", "lastModified": None}]
            if sql == f"SELECT COUNT(*) AS cnt FROM {props}":
                return [{"cnt": 1234}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(GRAPH)
        assert status["count"] == 1234
        assert status["count_kind"] == "exact"
        assert not any(GRAPH in sql for sql in _sqls(client))

    def test_graph_status_falls_back_to_limit_1_without_props(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if GRAPH in sql:
                raise RuntimeError("CLOUD_IO_INVALID_ARGUMENT: graph view")
            if "_props" in sql:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: props")
            if sql == f"DESCRIBE DETAIL {SEARCH}":
                return [{"format": "delta"}]
            if sql == f"SELECT 1 FROM {SEARCH} LIMIT 1":
                return [{"1": 1}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(GRAPH)
        assert status["count"] == 0
        assert status["count_kind"] == "exists_only"
        assert status["has_data"] is True


class TestCacheOffStatusFallsBackToLiveRows:
    """Search cache off: no props/entity-search companions exist.

    The graph must still read as populated. The fallback is one bounded
    ``LIMIT 1`` on the live relation (never a ``COUNT`` on the pass-through view).
    """

    def test_populated_graph_without_companions_is_exists_only(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {SEARCH}":
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: entity_search")
            if sql == f"DESCRIBE DETAIL {GRAPH}":
                raise RuntimeError(_VIEW_ERROR)
            if "_props" in sql or "_entity_search" in sql:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: companion")
            if sql == f"SELECT 1 FROM {GRAPH} LIMIT 1":
                return [{"1": 1}]
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(GRAPH)
        assert status["count_kind"] == "exists_only"
        assert status["has_data"] is True
        assert not any(sql.startswith("SELECT COUNT(") and GRAPH in sql for sql in _sqls(client))

    def test_empty_graph_without_companions_stays_empty(self):
        client = MagicMock()
        client.sql = None

        def _query(sql):
            if sql == f"DESCRIBE DETAIL {SEARCH}":
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: entity_search")
            if sql == f"DESCRIBE DETAIL {GRAPH}":
                raise RuntimeError(_VIEW_ERROR)
            if "_props" in sql or "_entity_search" in sql:
                raise RuntimeError("TABLE_OR_VIEW_NOT_FOUND: companion")
            if sql == f"SELECT 1 FROM {GRAPH} LIMIT 1":
                return []
            raise AssertionError(f"unexpected SQL: {sql}")

        client.execute_query.side_effect = _query
        store = MaterializedStore(client, domain=_domain())

        status = store.get_status(GRAPH)
        assert status["count_kind"] == "empty"
        assert status["has_data"] is False
