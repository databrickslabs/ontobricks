"""Immutable pinned evaluation manifest shared identically by parent and candidate arms."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from typing import Dict


@dataclass(frozen=True)
class SnapshotManifest:
    """Immutable pinned evaluation manifest shared identically by parent & candidate arms."""

    run_id: str
    domain: str
    parent_version: str
    parent_design_hash: str
    delta_versions: Dict[str, int]
    base_graph_hash: str
    overlay_revision: int
    valid_clock_iso: str
    policy_manifest_hash: str
    verifier_version: str = "slce-2.0"

    def digest(self) -> str:
        raw = json.dumps(asdict(self), sort_keys=True, default=str).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()
