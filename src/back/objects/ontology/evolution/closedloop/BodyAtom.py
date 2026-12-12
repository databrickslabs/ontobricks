"""Single typed condition over an entity attribute or predicate."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

from back.core.errors import ValidationError

VALID_OPS = frozenset({"eq", "ne", "gte", "gt", "lte", "lt", "in", "not_in"})
_NUMERIC_OPS = frozenset({"gte", "gt", "lte", "lt"})


def _to_finite_decimal(val: Any) -> Optional[Decimal]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, Decimal):
        return val if val.is_finite() else None
    if isinstance(val, (int, float)):
        try:
            d = Decimal(str(val))
        except InvalidOperation:
            return None
        return d if d.is_finite() else None
    if isinstance(val, str):
        text = val.strip()
        if not text:
            return None
        try:
            d = Decimal(text)
        except InvalidOperation:
            return None
        return d if d.is_finite() else None
    return None


@dataclass(frozen=True)
class BodyAtom:
    """Single typed condition over an entity attribute or predicate."""

    predicate: str
    op: str  # eq | ne | gte | gt | lte | lt | in | not_in
    value: Any

    def __post_init__(self) -> None:
        if not str(self.predicate or "").strip():
            raise ValidationError("BodyAtom predicate must be non-empty")
        if self.op not in VALID_OPS:
            raise ValidationError(f"Unsupported BodyAtom operator {self.op!r}")
        if self.op in _NUMERIC_OPS and _to_finite_decimal(self.value) is None:
            raise ValidationError(f"Numeric operator {self.op!r} requires finite numeric value, got {self.value!r}")
        if self.op in ("in", "not_in") and (
            isinstance(self.value, (str, bytes))
            or not isinstance(self.value, (list, tuple, set, frozenset))
        ):
            raise ValidationError(f"Operator {self.op!r} requires a collection value, not {type(self.value).__name__}")

    @staticmethod
    def _scalar_key(val: Any) -> str:
        if isinstance(val, bool):
            return f"bool:{val}"
        if isinstance(val, (int, float, Decimal)):
            num = _to_finite_decimal(val)
            if num is not None:
                norm = num.normalize()
                return f"num:{format(norm, 'f') if 'E' not in str(norm) else str(norm)}"
        return f"str:{val}"

    def canonical_value_key(self) -> str:
        """Canonical representation so ``500`` and ``500.0`` deduplicate without collapsing bool vs str."""
        if self.op in ("in", "not_in"):
            return f"set:{sorted(self._scalar_key(x) for x in self.value)}"
        if self.op in _NUMERIC_OPS:
            num = _to_finite_decimal(self.value)
            if num is not None:
                norm = num.normalize()
                return f"num:{format(norm, 'f') if 'E' not in str(norm) else str(norm)}"
        return self._scalar_key(self.value)

    def evaluate(self, actual: Any) -> bool:
        if actual is None:
            return False
        if isinstance(actual, (list, tuple, set, frozenset)):
            if not actual:
                return False
            if self.op in ("ne", "not_in"):
                return all(self._eval_scalar(item) for item in actual)
            return any(self._eval_scalar(item) for item in actual)
        return self._eval_scalar(actual)

    def _eval_scalar(self, actual: Any) -> bool:
        if actual is None:
            return False
        if self.op in ("eq", "ne"):
            eq = self._scalar_equal(actual, self.value)
            return eq if self.op == "eq" else (not eq)
        if self.op in _NUMERIC_OPS:
            lhs = _to_finite_decimal(actual)
            rhs = _to_finite_decimal(self.value)
            if lhs is None or rhs is None:
                return False
            if self.op == "gte":
                return lhs >= rhs
            if self.op == "gt":
                return lhs > rhs
            if self.op == "lte":
                return lhs <= rhs
            return lhs < rhs
        if self.op == "in":
            return any(self._scalar_equal(actual, elem) for elem in self.value)
        return all(not self._scalar_equal(actual, elem) for elem in self.value)

    @staticmethod
    def _scalar_equal(lhs: Any, rhs: Any) -> bool:
        if isinstance(lhs, bool) or isinstance(rhs, bool):
            return isinstance(lhs, bool) and isinstance(rhs, bool) and lhs is rhs
        if isinstance(rhs, (int, float, Decimal)) or isinstance(lhs, (int, float, Decimal)):
            ld = _to_finite_decimal(lhs)
            rd = _to_finite_decimal(rhs)
            if ld is not None and rd is not None:
                return ld == rd
        return lhs == rhs
