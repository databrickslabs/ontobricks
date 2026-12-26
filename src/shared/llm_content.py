"""Join Claude-style response content blocks into plain text.

Claude endpoints (e.g. Claude 5.x behind the AI Gateway) return
``message.content`` as a list of blocks — reasoning, text, tool use —
instead of a string. Callers that treat content as text must join the
blocks first; this lives in ``shared/`` because both ``agents`` and
``back.core`` need it and ``back.core`` may not import ``agents``.
"""

from __future__ import annotations


def join_content_blocks(content: object) -> str:
    """Return the text of a message ``content`` payload.

    A list of blocks is joined by each block's text (plain string items
    pass through, blocks without a ``text`` key contribute nothing); a
    string passes through unchanged; anything else (None included) is "".
    """
    if isinstance(content, list):
        return "".join(b if isinstance(b, str) else b.get("text", "") for b in content)
    if isinstance(content, str):
        return content
    return ""
