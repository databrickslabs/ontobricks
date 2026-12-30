"""``Builder.shape_data_relation``: the Serve-time shape of ``…_data``."""

from unittest.mock import MagicMock, patch

import pytest

from back.core.graphdb.delta.Builder import Builder

pytestmark = pytest.mark.unit


def _builder() -> Builder:
    domain = MagicMock()
    domain.info = {"name": "dom"}
    domain.current_version = 1
    domain.delta = {"catalog": "cat", "schema": "sch"}
    domain.ontology = {"base_uri": "http://ex/"}
    return Builder(domain, client=MagicMock())


def test_view_mode_rederives_the_relation_without_optimizing():
    builder = _builder()
    with patch(
        "back.core.graphdb.delta.materialize.apply_data_relation"
    ) as apply, patch(
        "back.core.graphdb.delta.materialize.optimize_table"
    ) as optimize:
        builder.shape_data_relation("view")

    assert apply.call_args.kwargs == {"mode": "view"}
    optimize.assert_not_called()


def test_table_mode_copies_then_compacts_the_data_table():
    builder = _builder()
    with patch(
        "back.core.graphdb.delta.materialize.apply_data_relation"
    ) as apply, patch(
        "back.core.graphdb.delta.materialize.optimize_table"
    ) as optimize:
        builder.shape_data_relation("table")

    assert apply.call_args.kwargs == {"mode": "table"}
    optimize.assert_called_once()
    assert optimize.call_args[0][1] == builder.data_table_fqn()
