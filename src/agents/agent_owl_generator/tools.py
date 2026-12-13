"""
Tool assembly for the OWL Generator Agent.

Composes the set of tools available to this agent from the shared
``agents.tools`` package.

Tools available to the agent (bounded variants, issue #173):
  • list_documents / read_document / read_document_chunk — discover and read
    domain documents (outline + capped chunks for large documents)
  • get_metadata / get_table_columns / get_table_detail — inspect the
    database schema (compact outline + paged columns for wide tables)
"""

from typing import Callable, Dict, List

from agents.tools.context import ToolContext
from agents.tools.metadata import (
    BOUNDED_METADATA_TOOL_DEFINITIONS,
    BOUNDED_METADATA_TOOL_HANDLERS,
)
from agents.tools.documents import (
    BOUNDED_DOCUMENT_TOOL_DEFINITIONS,
    BOUNDED_DOCUMENT_TOOL_HANDLERS,
)

__all__ = ["ToolContext", "TOOL_DEFINITIONS", "TOOL_HANDLERS"]

TOOL_DEFINITIONS: List[dict] = (
    BOUNDED_DOCUMENT_TOOL_DEFINITIONS + BOUNDED_METADATA_TOOL_DEFINITIONS
)

TOOL_HANDLERS: Dict[str, Callable] = {
    **BOUNDED_DOCUMENT_TOOL_HANDLERS,
    **BOUNDED_METADATA_TOOL_HANDLERS,
}
