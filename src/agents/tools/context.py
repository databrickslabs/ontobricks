"""
Unified ToolContext shared by all agents.

Each agent populates the fields it needs; unused fields stay at their
default values.
"""

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Optional

if TYPE_CHECKING:
    from agents.agent_mapping_pge.contracts import EvalReport, SourceModel


@dataclass
class ToolContext:
    """Shared runtime context injected into every tool call."""

    # Common fields (used by all agents)
    host: str
    token: str
    metadata: dict = field(default_factory=dict)

    # OWL generator fields — registry-based document path
    registry: Optional[dict] = None
    domain_name: Optional[str] = None
    domain_folder: Optional[str] = None
    domain_version: Optional[str] = None

    # SQL Warehouse id retained for agent-call compatibility. Document tools
    # read durable sidecars and never use this field to start parsing.
    warehouse_id: str = ""

    # Auto-mapping fields
    client: Any = None
    ontology: Optional[dict] = None
    entity_mappings: list = field(default_factory=list)
    relationships: list = field(default_factory=list)
    documents: list = field(
        default_factory=list
    )  # Pre-loaded doc content: [{"name": str, "content": str}]
    # Called as on_mapping("entity" | "relationship", mapping) after each
    # accepted submit, so a running batch can stream per-item results.
    on_mapping: Optional[Callable[[str, dict], None]] = None

    # Auto-icon-assign fields
    icon_results: dict = field(default_factory=dict)

    # Ontology assistant fields – mutable references to the live ontology lists
    ontology_classes: list = field(default_factory=list)
    ontology_properties: list = field(default_factory=list)
    ontology_groups: list = field(default_factory=list)
    ontology_base_uri: str = ""
    ontology_dirty: bool = False
    assistant_options: Optional[dict] = None  # {question, options: [str], multi}
    entity_match_finder: Optional[Callable[[str], list]] = None
    entity_importer: Optional[Callable[[str, str, str, str, str], dict]] = None

    # Complex rule builder fields (``agent_complex_rule_builder``) – the live
    # CONSTRUCT draft written through ``update_draft`` and surfaced to the UI.
    rule_draft: Optional[dict] = None  # {name, description, query}
    rule_draft_ready: bool = False
    rule_options: Optional[dict] = None  # {question, options: [str], multi}

    # Design fixer (Sanity Checks Auto-fix) – terminal submit_fix_plan output
    submitted_fix_plan: Optional[dict] = None

    # Graph Chat agent fields (``agent_dtwin_chat``) – loopback REST caller
    dtwin_base_url: str = ""
    dtwin_session_cookies: dict = field(default_factory=dict)
    dtwin_session_headers: dict = field(default_factory=dict)
    dtwin_registry_params: dict = field(default_factory=dict)
    dtwin_domain_name: str = ""
    dtwin_include_inferred: bool = True
    dtwin_simulation_id: str = ""
    dtwin_ontology_labels: dict = field(default_factory=dict)  # uri/name → display label
    dtwin_class_actions: dict = field(default_factory=dict)
    # Manual Depth set by the user in the Graph Chat UI. Caps the traversal
    # the LLM may request from ``describe_entity``; None = no cap.
    dtwin_describe_depth: Optional[int] = None
    pending_action: dict | None = None

    # Mapping PGE planner output (``agent_mapping_pge``) – populated by the
    # ``submit_source_model`` terminal tool. Forward-ref string typing avoids a
    # circular import between ``agents.tools`` and ``agents.agent_mapping_pge``.
    source_model: Optional["SourceModel"] = None

    # Mapping PGE semantic critic output (``agent_mapping_pge``) – populated by
    # the ``submit_evaluation`` terminal tool of the Sprint 6 Critic agent.
    # Same forward-ref pattern as ``source_model`` to avoid a circular import.
    semantic_eval_report: Optional["EvalReport"] = None
