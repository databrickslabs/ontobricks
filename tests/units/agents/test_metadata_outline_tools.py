"""Bounded metadata tools for Stage-1 detection (issue #173).

``get_metadata`` is a compact outline (name, comment, column_count, first
column names), wide tables are read with ``get_table_columns`` in pages of
at most 100, and every truncation is stated in the result — never silent.
The shared ``tool_get_metadata`` used by other agents is unchanged.
"""

from __future__ import annotations

import json

import pytest

from agents.tools import metadata as md_tools
from agents.tools.context import ToolContext


def _table(name: str, n_cols: int, comment: str = "") -> dict:
    return {
        "name": name,
        "full_name": f"main.s.{name}",
        "comment": comment,
        "columns": [
            {"name": f"col_{i}", "type": "string", "comment": f"c{i}"}
            for i in range(n_cols)
        ],
    }


def _ctx(*tables) -> ToolContext:
    return ToolContext(host="h", token="t", metadata={"tables": list(tables)})


class TestOutline:
    def test_wide_table_outline_lists_count_and_first_names_with_note(self):
        out = json.loads(md_tools.tool_get_metadata_outline(_ctx(_table("wide", 450))))
        entry = out["tables"][0]
        assert entry["column_count"] == 450
        assert entry["columns"] == [f"col_{i}" for i in range(10)]
        assert "10 of 450 column names shown" in entry["_note"]
        assert "get_table_columns('main.s.wide', offset=10" in entry["_note"]

    def test_narrow_table_has_no_note(self):
        out = json.loads(md_tools.tool_get_metadata_outline(_ctx(_table("t", 4))))
        assert "_note" not in out["tables"][0]
        assert out["tables"][0]["columns"] == ["col_0", "col_1", "col_2", "col_3"]

    def test_many_tables_are_paged_and_counted(self):
        tables = [_table(f"t{i}", 18) for i in range(120)]
        first = json.loads(md_tools.tool_get_metadata_outline(_ctx(*tables)))
        assert first["returned"] == 50 and first["table_count"] == 120
        assert first["has_more"] is True
        assert "50 of 120 tables shown" in first["_message"]
        assert "get_metadata(offset=50)" in first["_message"]
        last = json.loads(
            md_tools.tool_get_metadata_outline(_ctx(*tables), offset=100, limit=500)
        )
        assert last["returned"] == 20 and last["has_more"] is False

    def test_outline_stays_small_for_100_tables(self):
        tables = [_table(f"t{i}", 18, comment="x" * 2000) for i in range(100)]
        raw = md_tools.tool_get_metadata_outline(_ctx(*tables), limit=100)
        out = json.loads(raw)
        assert out["returned"] == 100
        # Clipped comments are marked, never silently cut.
        assert out["tables"][0]["comment"].endswith("…")
        assert len(out["tables"][0]["comment"]) == md_tools._OUTLINE_COMMENT_CHARS
        assert len(raw) < 70_000

    def test_bad_paging_arguments_are_clamped(self):
        tables = [_table(f"t{i}", 2) for i in range(3)]
        out = json.loads(
            md_tools.tool_get_metadata_outline(_ctx(*tables), offset="x", limit=-4)
        )
        assert out["offset"] == 0 and out["returned"] == 1

    def test_no_metadata(self):
        out = json.loads(md_tools.tool_get_metadata_outline(_ctx()))
        assert out["error"] == "No metadata loaded"

    def test_outline_is_the_detection_get_metadata_handler(self):
        handlers = md_tools.BOUNDED_METADATA_TOOL_HANDLERS
        assert handlers["get_metadata"] is md_tools.tool_get_metadata_outline
        assert handlers["get_table_detail"] is md_tools.tool_get_table_detail_bounded
        names = [
            d["function"]["name"] for d in md_tools.BOUNDED_METADATA_TOOL_DEFINITIONS
        ]
        assert names == ["get_metadata", "get_table_columns", "get_table_detail"]

    def test_shared_tool_lists_are_unchanged(self):
        """Only the OWL generator uses the bounded lists (review on #173)."""
        assert md_tools.METADATA_TOOL_HANDLERS == {
            "get_metadata": md_tools.tool_get_metadata,
            "get_table_detail": md_tools.tool_get_table_detail,
        }
        names = [d["function"]["name"] for d in md_tools.METADATA_TOOL_DEFINITIONS]
        assert names == ["get_metadata", "get_table_detail"]


class TestTableColumns:
    def test_pages_a_450_column_table_completely(self):
        ctx = _ctx(_table("wide", 450))
        seen, offset = [], 0
        while True:
            page = json.loads(
                md_tools.tool_get_table_columns(
                    ctx, table_name="main.s.wide", offset=offset
                )
            )
            assert page["returned"] <= 100
            seen += [c["name"] for c in page["columns"]]
            if not page["has_more"]:
                break
            offset = page["next_offset"]
        assert seen == [f"col_{i}" for i in range(450)]
        assert "Columns 401-450 of 450 shown." == page["_message"]

    @pytest.mark.parametrize("limit", [500, "1000"])
    def test_limit_is_capped_at_100(self, limit):
        page = json.loads(
            md_tools.tool_get_table_columns(
                _ctx(_table("wide", 450)), table_name="wide", limit=limit
            )
        )
        assert page["returned"] == 100 and page["next_offset"] == 100

    def test_offset_past_the_end(self):
        page = json.loads(
            md_tools.tool_get_table_columns(
                _ctx(_table("t", 5)), table_name="t", offset=9
            )
        )
        assert page["returned"] == 0 and page["has_more"] is False
        assert "past the end" in page["_message"]

    def test_unknown_table_and_missing_name(self):
        assert (
            "not found"
            in json.loads(
                md_tools.tool_get_table_columns(_ctx(_table("t", 5)), table_name="nope")
            )["error"]
        )
        assert (
            json.loads(md_tools.tool_get_table_columns(_ctx()))["error"]
            == "table_name is required"
        )


class TestTableDetailBound:
    def test_wide_table_detail_is_capped_with_pointer(self):
        out = json.loads(
            md_tools.tool_get_table_detail_bounded(
                _ctx(_table("wide", 360)), table_name="wide"
            )
        )
        assert out["column_count"] == 360
        assert len(out["columns"]) == 100
        assert out["has_more"] is True
        assert "get_table_columns('main.s.wide', offset=100" in out["_note"]

    def test_small_table_detail_is_whole(self):
        out = json.loads(
            md_tools.tool_get_table_detail_bounded(
                _ctx(_table("t", 3)), table_name="main.s.t"
            )
        )
        assert len(out["columns"]) == 3 and "has_more" not in out

    def test_shared_table_detail_is_not_capped(self):
        out = json.loads(
            md_tools.tool_get_table_detail(_ctx(_table("wide", 360)), table_name="wide")
        )
        assert len(out["columns"]) == 360 and "has_more" not in out


def test_shared_get_metadata_for_other_agents_is_unchanged():
    """Auto-assignment, icon assignment and the mapping planner still get the
    full (capped, noted) listing with column types."""
    out = json.loads(md_tools.tool_get_metadata(_ctx(_table("wide", 120))))
    entry = out["tables"][0]
    assert len(entry["columns"]) == md_tools._MAX_COLUMNS_PER_TABLE
    assert entry["columns"][0]["type"] == "string"
    assert "_note" in entry
