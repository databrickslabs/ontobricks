"""
Complex Rule Builder Agent – tool definitions and handlers.

Read tools let the LLM ground its questions and generated SPARQL in the
**live loaded ontology** (classes / properties passed into ``run_agent`` and
exposed in-process via :class:`~agents.tools.context.ToolContext` — no HTTP
loopback). The write tool ``update_draft`` stashes the current draft on the
context so the engine can surface it to the editor's right-hand code pane after
each turn. The rule's kind is not a parameter: its query decides (CONSTRUCT
infers, DELETE removes).

Tools:
    * ``get_ontology_overview`` – class names + key data properties + all
      object properties (domain/range), so the agent uses real names.
    * ``describe_class``        – one class's data + object properties.
    * ``update_draft``          – (re)write the proposed rule.
"""

import json
import re
from typing import Callable, Dict, List

from agents.tools.context import ToolContext
from back.core.logging import get_logger
from back.core.reasoning.rules.rule_iris import shorten_ontology_iris

logger = get_logger(__name__)

def _local_name(uri_or_name: str) -> str:
    if not uri_or_name:
        return ""
    i = max(uri_or_name.rfind("#"), uri_or_name.rfind("/"))
    return uri_or_name[i + 1:] if i >= 0 else uri_or_name


def _ontology_local_names(ctx: ToolContext) -> List[str]:
    """Class, data-property and object-property names of the loaded ontology."""
    names = [c.get("name", "") for c in ctx.ontology_classes]
    for cls in ctx.ontology_classes:
        names.extend(dp.get("name", "") for dp in cls.get("dataProperties", []) or [])
    names.extend(p.get("name", "") for p in ctx.ontology_properties)
    return [n for n in names if n]


def _data_property_names(cls: dict) -> List[str]:
    out: List[str] = []
    for dp in cls.get("dataProperties", []) or []:
        name = dp.get("name") or dp.get("localName") or _local_name(dp.get("uri", ""))
        if name:
            out.append(name)
    return out


def _object_properties_for_class(ctx: ToolContext, class_name: str) -> List[dict]:
    """Object properties whose domain is *class_name* (localname, case-insensitive)."""
    target = (class_name or "").lower()
    out: List[dict] = []
    for p in ctx.ontology_properties:
        dom = (p.get("domain") or "")
        if dom.lower() == target or _local_name(dom).lower() == target:
            out.append(
                {
                    "name": p.get("name", ""),
                    "label": p.get("label", ""),
                    "range": p.get("range", ""),
                    "direction": p.get("direction", "forward"),
                    "type": p.get("type", ""),
                }
            )
    return out


def _incoming_properties_for_class(ctx: ToolContext, class_name: str) -> List[dict]:
    """Object properties whose range is *class_name* (localname, case-insensitive)."""
    target = (class_name or "").lower()
    return [
        {"name": p.get("name", ""), "domain": p.get("domain", "")}
        for p in ctx.ontology_properties
        if target
        and target in ((p.get("range") or "").lower(), _local_name(p.get("range") or "").lower())
    ]


# =====================================================
# Read tools
# =====================================================


def tool_get_ontology_overview(ctx: ToolContext, **_kwargs) -> str:
    """Return a compact overview of the loaded ontology."""
    classes = []
    for cls in ctx.ontology_classes:
        classes.append(
            {
                "name": cls.get("name", ""),
                "label": cls.get("label", ""),
                "parent": cls.get("parent", ""),
                "dataProperties": _data_property_names(cls),
            }
        )
    properties = []
    for p in ctx.ontology_properties:
        properties.append(
            {
                "name": p.get("name", ""),
                "domain": p.get("domain", ""),
                "range": p.get("range", ""),
                "type": p.get("type", ""),
            }
        )
    return json.dumps(
        {
            "classes": classes,
            "properties": properties,
            "base_uri": ctx.ontology_base_uri,
            "class_count": len(classes),
            "property_count": len(properties),
        }
    )


def tool_describe_class(ctx: ToolContext, *, name: str = "", **_kwargs) -> str:
    """Return one class's data properties and its outgoing + incoming relationships."""
    target = (name or "").lower()
    cls = next(
        (
            c
            for c in ctx.ontology_classes
            if (c.get("name", "").lower() == target)
            or (_local_name(c.get("uri", "")).lower() == target)
        ),
        None,
    )
    if cls is None:
        return json.dumps({"error": f"Class '{name}' not found"})
    return json.dumps(
        {
            "name": cls.get("name", ""),
            "label": cls.get("label", ""),
            "description": cls.get("description", ""),
            "parent": cls.get("parent", ""),
            "dataProperties": _data_property_names(cls),
            "objectProperties": _object_properties_for_class(ctx, cls.get("name", "")),
            "incomingProperties": _incoming_properties_for_class(ctx, cls.get("name", "")),
        }
    )


# =====================================================
# Write tool
# =====================================================


def tool_update_draft(
    ctx: ToolContext,
    *,
    name: str = "",
    description: str = "",
    query: str = "",
    ready: bool = False,
    **_kwargs,
) -> str:
    """(Re)write the proposed draft shown in the editor's code pane.

    Ontology IRIs written in full are shortened to ``:name`` so the draft uses
    the same names the rule compiler resolves to the stored triples.
    """
    query = shorten_ontology_iris(
        query or "", ctx.ontology_base_uri, _ontology_local_names(ctx)
    )
    ctx.rule_draft = {
        "name": name or "",
        "description": description or "",
        "query": query,
    }
    ctx.rule_draft_ready = bool(ready)
    logger.info(
        "agent_complex_rule_builder: draft updated (ready=%s, query_len=%d)",
        ctx.rule_draft_ready,
        len(query or ""),
    )
    return json.dumps({"ok": True, "ready": ctx.rule_draft_ready})


# Catch-all answers the LLM sometimes adds; the UI provides its own
# "Something else…" control that focuses the text box instead.
_CATCH_ALL_RE = re.compile(
    r"^(something else|other|others|none of (the above|these)|else)\s*(\(.*\))?\s*[….]*$",
    re.IGNORECASE,
)


def _option_label(option) -> str:
    """Best-effort text of one option (LLMs sometimes send ``{label: ...}``)."""
    if isinstance(option, dict):
        for key in ("label", "text", "value", "name", "title"):
            if option.get(key):
                return str(option[key]).strip()
        return ""
    return str(option).strip()


def _clean_options(options) -> List[str]:
    """Coerce to unique non-empty strings, dropping catch-all answers."""
    if isinstance(options, str):
        options = [options]
    out: List[str] = []
    seen = set()
    for option in options or []:
        label = _option_label(option)
        key = label.lower()
        if not label or key in seen or _CATCH_ALL_RE.match(label):
            continue
        seen.add(key)
        out.append(label)
    return out


def tool_propose_options(
    ctx: ToolContext,
    *,
    question: str = "",
    options=None,
    multi: bool = False,
    **_kwargs,
) -> str:
    """Offer the user a small set of clickable answers for the next question.

    Rendered in the chat as pills (single-select) or checkboxes + Send
    (multi-select). A per-turn hint only; it does not touch the draft.
    One question per turn: the chat shows a single options group, so a second
    call is refused instead of silently replacing the first question.
    """
    if ctx.rule_options:
        return json.dumps({
            "ok": False,
            "error": (
                "You already asked a question this turn: "
                f"{ctx.rule_options.get('question') or '(no text)'!r}. Ask one question "
                "at a time: end the turn with that question and wait for the answer."
            ),
        })
    clean = _clean_options(options)
    if len(clean) == 1:
        return json.dumps({
            "ok": False,
            "error": (
                "A question needs at least two answers. If only one makes sense, "
                "use it and say so in your reply instead of asking."
            ),
        })
    ctx.rule_options = (
        {"question": question or "", "options": clean, "multi": bool(multi)}
        if clean
        else None
    )
    logger.info(
        "agent_complex_rule_builder: propose_options (count=%d, multi=%s)",
        len(clean),
        bool(multi),
    )
    return json.dumps({"ok": True, "count": len(clean)})


# =====================================================
# Tool schemas
# =====================================================

_GET_OVERVIEW_DEF = {
    "type": "function",
    "function": {
        "name": "get_ontology_overview",
        "description": (
            "Get a compact overview of the loaded ontology: class names with "
            "their data properties, and all object properties with domain/range. "
            "Call this first to learn the real names before asking questions or "
            "writing the query."
        ),
        "parameters": {"type": "object", "properties": {}, "required": []},
    },
}

_DESCRIBE_CLASS_DEF = {
    "type": "function",
    "function": {
        "name": "describe_class",
        "description": (
            "Get one class's data properties, the object properties whose "
            "domain is that class (with ranges) and the incoming ones whose "
            "range is that class (with domains). Use to confirm exact property "
            "names before writing the query."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "The class name (e.g. 'Customer').",
                }
            },
            "required": ["name"],
        },
    },
}

_UPDATE_DRAFT_DEF = {
    "type": "function",
    "function": {
        "name": "update_draft",
        "description": (
            "Write or rewrite the proposed rule shown to the user in the code "
            "pane: a SPARQL CONSTRUCT (infers triples) or a SPARQL DELETE (hides "
            "triples); the query's first keyword sets the rule type. Call this "
            "whenever the query materially changes. Set ready=true only when the "
            "query is complete and self-consistent."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "name": {
                    "type": "string",
                    "description": "Short rule name (e.g. 'InferHighValueCustomer').",
                },
                "description": {
                    "type": "string",
                    "description": "One-line description of what the rule infers or removes.",
                },
                "query": {
                    "type": "string",
                    "description": (
                        "The full query: CONSTRUCT { ... } WHERE { ... } for a construct, "
                        "or DELETE { ... } WHERE { ... } / DELETE WHERE { ... } / "
                        "DELETE DATA { ... } for a removal."
                    ),
                },
                "ready": {
                    "type": "boolean",
                    "description": "True when the query is complete and ready to save.",
                },
            },
            "required": ["query"],
        },
    },
}

_PROPOSE_OPTIONS_DEF = {
    "type": "function",
    "function": {
        "name": "propose_options",
        "description": (
            "Offer the user a short list of clickable answers for a "
            "discrete-choice question you are asking this turn (e.g. a yes/no "
            "confirmation, a choice between a few named values, an operator, a "
            "set of properties). The UI renders them as pills (single choice) or "
            "checkboxes with a Send button (multi). Use ONLY for questions with a "
            "small, well-defined answer set — never for open-ended questions. "
            "Set multi=true only when more than one answer can legitimately "
            "apply. Keep your natural-language reply to the short question "
            "itself; do not also list the options."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "question": {
                    "type": "string",
                    "description": "The short question being asked.",
                },
                "options": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "The candidate answers to show as controls.",
                },
                "multi": {
                    "type": "boolean",
                    "description": "True if the user may pick more than one answer.",
                },
            },
            "required": ["options"],
        },
    },
}

TOOL_DEFINITIONS: List[dict] = [
    _GET_OVERVIEW_DEF,
    _DESCRIBE_CLASS_DEF,
    _UPDATE_DRAFT_DEF,
    _PROPOSE_OPTIONS_DEF,
]

TOOL_HANDLERS: Dict[str, Callable] = {
    "get_ontology_overview": tool_get_ontology_overview,
    "describe_class": tool_describe_class,
    "update_draft": tool_update_draft,
    "propose_options": tool_propose_options,
}
