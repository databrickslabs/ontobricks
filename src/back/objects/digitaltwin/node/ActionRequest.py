"""Canonical Kinetic action invocation request with deterministic arg hashing."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Any, Dict, Optional, Tuple

from back.core.errors import ValidationError


def _normalize_value(val: Any) -> Any:
    if val is None or isinstance(val, (bool, int, float, str)):
        return val
    if isinstance(val, datetime):
        return {"__type__": "datetime", "v": val.isoformat()}
    if isinstance(val, Decimal):
        return {"__type__": "decimal", "v": str(val)}
    if isinstance(val, dict):
        out: Dict[str, Any] = {}
        for k, v in val.items():
            if not isinstance(k, str):
                raise ValidationError(f"Action args keys must be strings, got {type(k).__name__}")
            out[k] = _normalize_value(v)
        return out
    if isinstance(val, (list, tuple)):
        return [_normalize_value(item) for item in val]
    raise ValidationError(f"Unsupported value type in action args: {type(val).__name__}")


@dataclass(frozen=True)
class ActionRequest:
    """Canonical action invocation arriving from Chat confirm, REST, or MCP."""

    action_id: str
    domain: str
    action_name: str
    entity_id: str
    actor: str
    actor_roles: Tuple[str, ...]
    args: Dict[str, Any] = field(default_factory=dict)
    confirmation_token: str = ""
    confirmed_actor: str = ""
    confirmed_action: str = ""
    confirmed_args_hash: str = ""
    confirmed_domain: str = ""
    confirmed_entity_id: str = ""
    valid_time: Optional[datetime] = None

    @staticmethod
    def canonical_args_hash(args: Dict[str, Any]) -> str:
        """Hash normalized action arguments with unambiguous type tagging."""
        normalized = _normalize_value(args or {})
        raw = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def receipt_args_fingerprint(self) -> str:
        """Bind normalized args and explicit ``valid_time`` for idempotency checks."""
        payload: Dict[str, Any] = {"args": _normalize_value(self.args or {})}
        if self.valid_time is not None:
            payload["valid_time"] = self.valid_time.isoformat()
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
