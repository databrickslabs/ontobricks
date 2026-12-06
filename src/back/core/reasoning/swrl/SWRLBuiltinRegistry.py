"""SWRL built-in registry — maps built-in names to SQL / Cypher expressions.

Each built-in has a ``name``, ``arity``, ``category``, and templates for
both SQL and Cypher translation.  Templates use positional placeholders
``{0}``, ``{1}``, ... that the translator fills with bound variable
references or literal values.
"""

from typing import Dict, Optional

from back.core.reasoning.swrl.SWRLBuiltin import SWRLBuiltin
from back.core.w3c.rdf_utils import uri_local_name


class SWRLBuiltinRegistry:
    """Class-based registry for SWRL built-in predicates.

    All methods are class-level or static; no instance is needed.
    The registry is populated once at class-definition time.
    """

    _BUILTINS: Dict[str, SWRLBuiltin] = {}

    # ------------------------------------------------------------------
    # Registry population
    # ------------------------------------------------------------------

    @classmethod
    def _register(cls, b: SWRLBuiltin) -> None:
        cls._BUILTINS[b.name.lower()] = b

    @classmethod
    def _init_builtins(cls) -> None:
        """Populate the built-in registry (called once at module load)."""
        r = cls._register

        # -- Comparison ------------------------------------------------
        r(
            SWRLBuiltin(
                "greaterThan",
                2,
                "comparison",
                "TRY_CAST({0} AS DOUBLE) > TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) > CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "lessThan",
                2,
                "comparison",
                "TRY_CAST({0} AS DOUBLE) < TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) < CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "greaterThanOrEqual",
                2,
                "comparison",
                "TRY_CAST({0} AS DOUBLE) >= TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) >= CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "lessThanOrEqual",
                2,
                "comparison",
                "TRY_CAST({0} AS DOUBLE) <= TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) <= CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(SWRLBuiltin("equal", 2, "comparison", "{0} = {1}", "{0} = {1}"))
        r(SWRLBuiltin("notEqual", 2, "comparison", "{0} <> {1}", "{0} <> {1}"))

        # -- Math ------------------------------------------------------
        r(
            SWRLBuiltin(
                "add",
                3,
                "math",
                "TRY_CAST({0} AS DOUBLE) + TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) + CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "subtract",
                3,
                "math",
                "TRY_CAST({0} AS DOUBLE) - TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) - CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "multiply",
                3,
                "math",
                "TRY_CAST({0} AS DOUBLE) * TRY_CAST({1} AS DOUBLE)",
                "CAST({0} AS DOUBLE) * CAST({1} AS DOUBLE)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "divide",
                3,
                "math",
                "TRY_CAST({0} AS DOUBLE) / NULLIF(TRY_CAST({1} AS DOUBLE), 0)",
                "CASE WHEN CAST({1} AS DOUBLE) = 0 THEN null ELSE CAST({0} AS DOUBLE) / CAST({1} AS DOUBLE) END",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "mod",
                3,
                "math",
                "MOD(TRY_CAST({0} AS BIGINT), TRY_CAST({1} AS BIGINT))",
                "CAST({0} AS INT64) % CAST({1} AS INT64)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "abs",
                2,
                "math",
                "ABS(TRY_CAST({0} AS DOUBLE))",
                "abs(CAST({0} AS DOUBLE))",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "round",
                2,
                "math",
                "ROUND(TRY_CAST({0} AS DOUBLE))",
                "round(CAST({0} AS DOUBLE), 0)",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "ceiling",
                2,
                "math",
                "CEIL(TRY_CAST({0} AS DOUBLE))",
                "ceil(CAST({0} AS DOUBLE))",
                cast_numeric=True,
            )
        )
        r(
            SWRLBuiltin(
                "floor",
                2,
                "math",
                "FLOOR(TRY_CAST({0} AS DOUBLE))",
                "floor(CAST({0} AS DOUBLE))",
                cast_numeric=True,
            )
        )

        # -- String ----------------------------------------------------
        r(
            SWRLBuiltin(
                "startsWith",
                2,
                "string",
                "{0} LIKE CONCAT({1}, '%%')",
                "starts with({0}, {1})",
            )
        )
        r(
            SWRLBuiltin(
                "endsWith",
                2,
                "string",
                "{0} LIKE CONCAT('%%', {1})",
                "ends with({0}, {1})",
            )
        )
        r(
            SWRLBuiltin(
                "contains",
                2,
                "string",
                "{0} LIKE CONCAT('%%', {1}, '%%')",
                "contains({0}, {1})",
            )
        )
        r(SWRLBuiltin("stringLength", 2, "string", "LENGTH({0})", "size({0})"))
        r(SWRLBuiltin("upperCase", 2, "string", "UPPER({0})", "toUpper({0})"))
        r(SWRLBuiltin("lowerCase", 2, "string", "LOWER({0})", "toLower({0})"))
        r(SWRLBuiltin("matches", 2, "string", "{0} RLIKE {1}", "{0} =~ {1}"))

        # -- Date/Time -------------------------------------------------
        r(
            SWRLBuiltin(
                "before",
                2,
                "date",
                "TRY_CAST({0} AS TIMESTAMP) < TRY_CAST({1} AS TIMESTAMP)",
                "datetime({0}) < datetime({1})",
            )
        )
        r(
            SWRLBuiltin(
                "after",
                2,
                "date",
                "TRY_CAST({0} AS TIMESTAMP) > TRY_CAST({1} AS TIMESTAMP)",
                "datetime({0}) > datetime({1})",
            )
        )
        r(
            SWRLBuiltin(
                "dateDiff",
                3,
                "date",
                "DATEDIFF(TRY_CAST({0} AS DATE), TRY_CAST({1} AS DATE))",
                "duration.between(datetime({1}), datetime({0})).days",
            )
        )
        r(SWRLBuiltin("now", 1, "date", "CURRENT_TIMESTAMP()", "datetime()"))

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize(name: str) -> str:
        """Case-fold *name* and drop its namespace.

        Accepts the bare name, the editor's ``swrlb:``/``swrl:`` prefix and a
        full IRI (``http://www.w3.org/2003/11/swrlb#greaterThanOrEqual``).
        """
        local = uri_local_name(name).lower()
        for prefix in ("swrlb:", "swrl:"):
            if local.startswith(prefix):
                return local[len(prefix) :]
        return local

    @classmethod
    def get(cls, name: str) -> Optional[SWRLBuiltin]:
        """Look up a built-in by name (case-insensitive, prefix-tolerant)."""
        return cls._BUILTINS.get(cls._normalize(name))

    @classmethod
    def is_builtin(cls, name: str) -> bool:
        """Return True if *name* is a registered built-in."""
        return cls._normalize(name) in cls._BUILTINS

    @classmethod
    def all(cls) -> Dict[str, SWRLBuiltin]:
        """Return a copy of the full registry."""
        return dict(cls._BUILTINS)

    @classmethod
    def by_category(cls) -> Dict[str, list]:
        """Return built-ins grouped by category for UI consumption."""
        groups: Dict[str, list] = {}
        for b in cls._BUILTINS.values():
            groups.setdefault(b.category, []).append(
                {
                    "name": b.name,
                    "arity": b.arity,
                    "category": b.category,
                }
            )
        return groups

    # ------------------------------------------------------------------
    # Literal helpers (stateless utilities)
    # ------------------------------------------------------------------

    @staticmethod
    def is_literal(token: str) -> bool:
        """Return True if *token* is a literal value (not a variable).

        Variables start with ``?``.  Quoted strings and bare numbers are literals.
        """
        return not token.startswith("?")

    @staticmethod
    def _strip_literal_quotes(token: str) -> Optional[str]:
        """Return the value inside *token*'s SWRL string quotes, or None."""
        if token.startswith('"') and token.endswith('"'):
            return token[1:-1]
        if token.startswith("'") and token.endswith("'"):
            return token[1:-1]
        return None

    @staticmethod
    def literal_sql(token: str) -> str:
        """Convert a SWRL literal token to a SQL literal expression.

        Single quotes in the value are doubled (``'`` -> ``''``) so a rule
        literal such as ``"O'Brien"`` compiles to one SQL string instead of
        a syntactically broken — or injectable — WHERE fragment.
        """
        inner = SWRLBuiltinRegistry._strip_literal_quotes(token)
        if inner is None:
            try:
                float(token)
                return token
            except ValueError:
                inner = token
        escaped = inner.replace("'", "''")
        return f"'{escaped}'"

    @staticmethod
    def literal_cypher(token: str) -> str:
        """Convert a SWRL literal token to a Cypher literal expression.

        The value is re-emitted as one double-quoted Cypher string with
        ``"`` and ``\\`` escaped, so quotes inside the value cannot
        terminate the literal early.
        """
        inner = SWRLBuiltinRegistry._strip_literal_quotes(token)
        if inner is None:
            try:
                float(token)
                return token
            except ValueError:
                inner = token
        escaped = inner.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'


# Populate the registry once at import time
SWRLBuiltinRegistry._init_builtins()
