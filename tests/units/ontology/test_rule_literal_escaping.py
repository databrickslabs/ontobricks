"""Regression tests for SQL and Cypher literal escaping in SHACL rule built-ins."""

import pytest

from back.core.helpers import SQL_DIALECT_POSTGRES, SQL_DIALECT_SPARK
from back.core.reasoning.shacl_rules.RuleBuiltinRegistry import RuleBuiltinRegistry
from back.core.reasoning.shacl_rules.ShaclFlatSqlBackend import ShaclFlatSqlBackend


class TestLiteralSql:
    @pytest.mark.parametrize(
        "token,expected",
        [
            ("18", "18"),
            ("-3.14", "-3.14"),
            ("1e5", "1e5"),
            ('"hello"', "'hello'"),
            ("'hello'", "'hello'"),
            ("Gold", "'Gold'"),
            ('""', "''"),
            ("''", "''"),
        ],
    )
    def test_happy_paths(self, token, expected):
        assert RuleBuiltinRegistry.literal_sql(token) == expected

    @pytest.mark.parametrize(
        "token,expected",
        [
            ('"O\'Brien"', "'O''Brien'"),
            ("'O'Brien'", "'O''Brien'"),
            ("O'Brien", "'O''Brien'"),
            ("'", "''''"),
        ],
    )
    def test_single_quote_escaping(self, token, expected):
        assert RuleBuiltinRegistry.literal_sql(token) == expected

    def test_spark_escapes_backslashes_and_prevents_injection(self):
        # Backslash before quote must be doubled so Spark cannot escape the closing quote.
        assert (
            RuleBuiltinRegistry.literal_sql("x\\' OR 1=1 --", SQL_DIALECT_SPARK)
            == "'x\\\\'' OR 1=1 --'"
        )
        # Trailing backslash must not escape the closing quote.
        assert RuleBuiltinRegistry.literal_sql("abc\\", SQL_DIALECT_SPARK) == "'abc\\\\'"

    def test_postgres_preserves_backslashes(self):
        # Postgres runs with standard_conforming_strings=on: backslashes are literal.
        assert RuleBuiltinRegistry.literal_sql("abc\\", SQL_DIALECT_POSTGRES) == "'abc\\'"
        assert (
            RuleBuiltinRegistry.literal_sql("x\\' OR 1=1 --", SQL_DIALECT_POSTGRES)
            == "'x\\'' OR 1=1 --'"
        )

    @pytest.mark.parametrize("token", ["nan", "inf", "-inf", "1_000", " 18 "])
    def test_non_sql_numerics_are_quoted(self, token):
        assert RuleBuiltinRegistry.literal_sql(token) == f"'{token}'"


class TestLiteralCypher:
    @pytest.mark.parametrize(
        "token,expected",
        [
            ("18", "18"),
            ('"hello"', '"hello"'),
            ("'hello'", '"hello"'),
            ("Gold", '"Gold"'),
            ("'say \"hi\"'", '"say \\"hi\\""'),
            ("'a\\b'", '"a\\\\b"'),
            ("nan", '"nan"'),
        ],
    )
    def test_literal_cypher(self, token, expected):
        assert RuleBuiltinRegistry.literal_cypher(token) == expected


class TestShaclFlatSqlBackendEscaping:
    def test_builtin_filter_escapes_quotes_and_backslashes_spark(self):
        atoms = [{"name": "contains", "args": ["?x", '"O\'Brien"']}]
        filters = ShaclFlatSqlBackend._build_builtin_filters(
            atoms, {"x": ("t", "c")}, dialect=SQL_DIALECT_SPARK
        )
        assert filters == ["t.c LIKE CONCAT('%%', 'O''Brien', '%%')"]

        atoms_bs = [{"name": "contains", "args": ["?x", "abc\\"]}]
        filters_bs = ShaclFlatSqlBackend._build_builtin_filters(
            atoms_bs, {"x": ("t", "c")}, dialect=SQL_DIALECT_SPARK
        )
        assert filters_bs == ["t.c LIKE CONCAT('%%', 'abc\\\\', '%%')"]

    def test_builtin_filter_respects_postgres_dialect(self):
        atoms = [{"name": "contains", "args": ["?x", "abc\\"]}]
        filters = ShaclFlatSqlBackend._build_builtin_filters(
            atoms, {"x": ("t", "c")}, dialect=SQL_DIALECT_POSTGRES
        )
        assert filters == ["t.c LIKE CONCAT('%%', 'abc\\', '%%')"]
