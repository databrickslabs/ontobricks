"""Capability interface: bitemporal override history and projection store."""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, Optional, Sequence

from back.core.graphdb.FactClaim import FactClaim


class TemporalOverrideStore(ABC):
    """Backend-agnostic contract for bitemporal ABox overrides."""

    @abstractmethod
    def ensure_tables(self, cur: Any) -> None:
        """Create bitemporal history, conflict, counter, and overrides tables."""

    @abstractmethod
    def next_revision(self, cur: Any, domain: str) -> int:
        """Atomically allocate the next monotonic revision for *domain*."""

    @abstractmethod
    def assert_claim(
        self,
        cur: Any,
        claim: FactClaim,
        *,
        recorded_rev: Optional[int] = None,
        project_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Write one bitemporal claim or retraction and optionally project ``_overrides``."""

    @abstractmethod
    def assert_claims(
        self,
        cur: Any,
        claims: Sequence[FactClaim],
        *,
        project_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Write a batch of same-domain claims atomically under one newly reserved revision."""

    @abstractmethod
    def read_as_of(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        *,
        valid_time: datetime,
        recorded_rev: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Read effective value(s) on both valid-time and recorded-revision axes."""

    @abstractmethod
    def project_key(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicate: str,
        valid_time: datetime,
    ) -> Dict[str, Any]:
        """Synchronize ``_overrides`` for ``(subject, predicate)`` at *valid_time*."""

    @abstractmethod
    def rebuild_projection(self, cur: Any, domain: str, valid_time: datetime) -> int:
        """Deterministically re-project every key in *domain* from history."""

    @abstractmethod
    def effective_entity_state(
        self,
        cur: Any,
        domain: str,
        subject: str,
        predicates: Sequence[str],
        *,
        valid_time: datetime,
    ) -> Dict[str, Any]:
        """Load base state overlaid with bitemporal truth, deleting conflicted/retracted keys."""

    @abstractmethod
    def resolve_conflict(
        self,
        cur: Any,
        conflict_id: str,
        winning_claim: FactClaim,
        *,
        recorded_rev: Optional[int] = None,
        project_at: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """Resolve an open ``FactConflict`` by superseding both competing claims."""
