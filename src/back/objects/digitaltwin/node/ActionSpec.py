"""Typed Kinetic transition specification with Pre/Post SHACL invariants.

Naming note: ``ActionSpec`` / ``ActionRequest`` / ``GuardedActionService`` add
an opt-in SHACL + transactional commit guard around OntoBricks' existing
class-declared UC Function and Databricks Job ``actions`` (``NodeContextService``
/ ``JobActionService``); they do not replace the action registry schema.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class ActionSpec:
    """Typed Kinetic transition with explicit Pre/Post SHACL invariants and write footprint."""

    name: str
    target_class_uri: str
    allowed_roles: Tuple[str, ...]
    requires_confirmation: bool
    allowed_predicates: Tuple[str, ...]
    pre_shapes: Tuple[Dict[str, Any], ...] = ()
    post_shapes: Tuple[Dict[str, Any], ...] = ()
    stage_effect: Optional[
        Callable[[Dict[str, Any], Dict[str, Any]], List[Tuple[str, str, str]]]
    ] = None
