"""Tests for joining Claude-style response content blocks (issue #362).

Claude 5.x behind the AI Gateway returns ``message.content`` as a list of
blocks (reasoning, text, ...), not a string. Both the agent engines and SQL
Wizard join them through this shared helper.
"""

from shared.llm_content import join_content_blocks


def test_joins_reasoning_and_text_blocks():
    content = [
        {"type": "reasoning", "reasoning": "thinking..."},
        {"type": "text", "text": "SELECT 1"},
    ]
    assert join_content_blocks(content) == "SELECT 1"


def test_joins_multiple_text_blocks_in_order():
    content = [
        {"type": "text", "text": "SELECT "},
        {"type": "text", "text": "1"},
    ]
    assert join_content_blocks(content) == "SELECT 1"


def test_plain_string_items_pass_through():
    assert join_content_blocks(["SELECT ", "1"]) == "SELECT 1"


def test_blocks_without_text_contribute_nothing():
    content = [{"type": "tool_use", "id": "t1"}, {"type": "text", "text": "ok"}]
    assert join_content_blocks(content) == "ok"


def test_a_plain_string_passes_through_unchanged():
    assert join_content_blocks("SELECT 1") == "SELECT 1"


def test_none_and_empty_become_empty_string():
    assert join_content_blocks(None) == ""
    assert join_content_blocks([]) == ""
    assert join_content_blocks("") == ""
