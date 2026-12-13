"""The phases of a Serve, as TaskManager steps (shown under the progress bar).

The pipeline and the targets name the phase they enter with
``ctx.report(pct, message, step=STEP_…)``; the task seeds these steps when it
is created so the UI can list them before they start.
"""

from __future__ import annotations

from typing import Dict, List

STEP_PIVOT = "pivot"
STEP_PROJECT = "project"
STEP_VIEWS = "views"
STEP_RULES = "rules"
STEP_COMPANIONS = "companions"
STEP_CHECK = "check"
STEP_SHAPE = "shape"

_PIVOT = {"name": STEP_PIVOT, "description": "Preparing the served pivot on the Lakehouse"}
_RULES = {"name": STEP_RULES, "description": "Applying selected business rules"}
_COMPANIONS = {"name": STEP_COMPANIONS, "description": "Rebuilding the search companions"}

_STEPS: Dict[str, List[Dict[str, str]]] = {
    "lakehouse": [
        {"name": STEP_CHECK, "description": "Checking the Lakehouse graph"},
        {"name": STEP_SHAPE, "description": "Shaping the served data relation"},
        _RULES,
        _COMPANIONS,
    ],
    "lakebase": [
        _PIVOT,
        {"name": STEP_PROJECT, "description": "Projecting the graph to Lakebase"},
        {"name": STEP_VIEWS, "description": "Creating the graph reader views"},
        _RULES,
        _COMPANIONS,
    ],
    "neo4j": [
        _PIVOT,
        {"name": STEP_PROJECT, "description": "Loading the graph into Neo4j"},
        _RULES,
    ],
}


def serve_steps(backend: str) -> List[Dict[str, str]]:
    """Fresh step definitions for a Serve to *backend* (one generic step if unknown)."""
    steps = _STEPS.get(backend)
    if steps is None:
        return [{"name": "serve", "description": "Projecting the graph to the serving backend"}]
    return [dict(s) for s in steps]
