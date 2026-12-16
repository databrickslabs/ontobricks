"""MCP describe_entity formatting contracts for paging metadata."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
MCP_SRC = REPO_ROOT / "src" / "mcp-server"

if str(MCP_SRC) not in sys.path:
    sys.path.insert(0, str(MCP_SRC))

from server.formatting import _format_find_response  # type: ignore[import-not-found]


def _page(offset: int = 0) -> dict:
    return {
        "success": True,
        "seed_count": 1,
        "depth": 1,
        "count": 2,
        "total": 7,
        "offset": offset,
        "entity_count": 3,
        "has_more": True,
        "triples": [
            {
                "subject": "https://ex/Customer/CUST1",
                "predicate": "http://www.w3.org/2000/01/rdf-schema#label",
                "object": "Cust One",
            },
            {
                "subject": "https://ex/Customer/CUST1",
                "predicate": "http://www.w3.org/1999/02/22-rdf-syntax-ns#type",
                "object": "https://ex/Customer",
            },
        ],
    }


def test_format_find_uses_exact_total():
    assert "2 of 7 triples" in _format_find_response(_page())


def test_format_find_hints_the_next_offset():
    text = _format_find_response(_page(offset=2))

    assert "call describe_entity again with offset=4 for more" in text


def test_format_find_lists_a_later_page_as_continued():
    text = _format_find_response(_page(offset=2))

    assert "Continued: triples 3–4 of 7" in text


def test_format_find_does_not_claim_matches_on_a_later_page():
    text = _format_find_response(_page(offset=2))

    assert "Matching Entities" not in text


def _two_subject_page(offset: int) -> dict:
    page = _page(offset=offset)
    page["triples"] = [
        {"subject": "https://ex/T/z-first", "predicate": "https://ex/name", "object": "Z"},
        {"subject": "https://ex/T/a-second", "predicate": "https://ex/name", "object": "A"},
    ]
    return page


def test_format_find_keeps_the_page_order_on_a_later_page():
    text = _format_find_response(_two_subject_page(offset=2))

    assert text.index("z-first") < text.index("a-second")


def test_format_find_keeps_the_page_order_of_matches():
    page = _two_subject_page(offset=0)
    page["seed_count"] = 2

    text = _format_find_response(page)

    assert text.index("z-first") < text.index("a-second")
