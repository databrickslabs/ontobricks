"""Table grouping for Stage-1 detection at scale (issue #173).

The grouper interface is ``group_tables(tables, *, max_tables, max_columns)``
and its output must be a partition: every table exactly once, budgets
respected (a single over-wide table may form its own group).
"""

from __future__ import annotations

import pytest

from agents.agent_owl_generator import table_grouping as tg


def _table(name: str, columns=(), comment: str = "", n_extra: int = 0) -> dict:
    cols = [{"name": c, "type": "string"} for c in columns]
    cols += [{"name": f"{name}_attr_{i}", "type": "string"} for i in range(n_extra)]
    return {
        "name": name,
        "full_name": f"main.s.{name}",
        "comment": comment,
        "columns": cols,
    }


def _warehouse(n_subjects: int = 25, per_subject: int = 4, n_cols: int = 18) -> list:
    """``n_subjects`` x ``per_subject`` tables; each table joins its subject's
    base table and the next subject (``<subject>_id`` columns)."""
    subjects = [f"subj{chr(97 + i // 26)}{chr(97 + i % 26)}" for i in range(n_subjects)]
    tables = []
    for i, subject in enumerate(subjects):
        nxt = subjects[(i + 1) % len(subjects)]
        for suffix in ["", "_line", "_event", "_note"][:per_subject]:
            cols = [f"{subject}{suffix}_id", f"{subject}_id", f"{nxt}_id"]
            tables.append(
                _table(f"{subject}{suffix}", cols, n_extra=n_cols - len(cols))
            )
    return tables


def _keys(groups) -> list:
    return sorted(t["full_name"] for g in groups for t in g)


def _assert_partition(tables, groups, max_tables, max_columns):
    assert _keys(groups) == sorted(
        t["full_name"] for t in tables
    ), "every table exactly once"
    for group in groups:
        assert group, "no empty group"
        assert len(group) <= max_tables
        if len(group) > 1:
            assert sum(tg.column_weight(t) for t in group) <= max_columns
    assert tg.is_valid_partition(
        tables, groups, max_tables=max_tables, max_columns=max_columns
    )


SHAPES = [
    pytest.param(_warehouse(25, 4, 18), 15, 300, id="100x18"),
    pytest.param(_warehouse(60, 4, 12), 15, 300, id="240x12"),
    pytest.param(_warehouse(10, 3, 40), 7, 120, id="30x40-tight"),
    pytest.param([_table("wide", n_extra=450)], 15, 300, id="one-wide-table"),
    pytest.param([_table("a", n_extra=5)], 1, 1, id="budget-1"),
    pytest.param([], 15, 300, id="empty"),
]


class TestGrouper:
    @pytest.mark.parametrize("tables, max_tables, max_columns", SHAPES)
    def test_output_is_a_partition_within_budgets(
        self, tables, max_tables, max_columns
    ):
        groups = tg.group_tables(tables, max_tables=max_tables, max_columns=max_columns)
        _assert_partition(tables, groups, max_tables, max_columns)

    def test_is_deterministic(self):
        tables = _warehouse()
        a = tg.group_tables(tables, max_tables=15, max_columns=300)
        b = tg.group_tables(list(tables), max_tables=15, max_columns=300)
        assert [[t["name"] for t in g] for g in a] == [
            [t["name"] for t in g] for g in b
        ]

    def test_join_hints_keep_related_tables_together(self):
        tables = [
            _table("customer", ["customer_id", "name"]),
            _table("invoice", ["invoice_id", "customer_id", "amount"]),
            _table("sensor", ["sensor_id", "reading"]),
            _table("sensor_reading", ["sensor_reading_id", "sensor_id"]),
        ]
        groups = tg.group_tables(tables, max_tables=2, max_columns=100)
        names = sorted(sorted(t["name"] for t in g) for g in groups)
        assert names == [["customer", "invoice"], ["sensor", "sensor_reading"]]

    def test_name_and_comment_similarity_group_without_join_keys(self):
        tables = [
            _table("billing_account", ["x"], comment="Customer billing accounts"),
            _table("meter_reading", ["y"], comment="Smart meter telemetry"),
            _table("billing_statement", ["z"], comment="Monthly billing statements"),
            _table("meter_device", ["w"], comment="Installed smart meter devices"),
        ]
        groups = tg.group_tables(tables, max_tables=2, max_columns=100)
        names = sorted(sorted(t["name"] for t in g) for g in groups)
        assert names == [
            ["billing_account", "billing_statement"],
            ["meter_device", "meter_reading"],
        ]

    def test_small_unrelated_leftovers_are_packed(self):
        tables = [_table(f"zz{i}x", [f"c{i}"]) for i in range(10)]
        groups = tg.group_tables(tables, max_tables=4, max_columns=100)
        assert [len(g) for g in groups] == [4, 4, 2]


class TestPartitionCheck:
    def test_partition_check_rejects_budget_violations(self):
        tables = _warehouse(2, 2, 10)
        assert not tg.is_valid_partition(
            tables, [tables], max_tables=3, max_columns=1000
        )
        assert not tg.is_valid_partition(
            tables, [tables], max_tables=10, max_columns=20
        )
        assert tg.is_valid_partition(
            [_table("wide", n_extra=500)],
            [[_table("wide", n_extra=500)]],
            max_tables=1,
            max_columns=10,
        )
