"""Regression tests for SWRL literal quote escaping (found 2026-12-06).

The rule editor emits SWRL built-in atoms whose literal arguments are
compiled straight into SQL WHERE fragments (``SWRLSQLBuiltinFilters``)
and Cypher predicates. Neither ``literal_sql`` nor ``literal_cypher``
escaped the quote characters of the target dialect, so any rule value
containing an apostrophe — ``contains(?x, "O'Brien")`` — produced a
syntactically broken (or injectable) statement and the whole inference
query failed.
"""

import pytest

from back.core.reasoning.swrl.SWRLBuiltinRegistry import SWRLBuiltinRegistry
from back.core.reasoning.swrl.SWRLSQLBuiltinFilters import SWRLSQLBuiltinFilters

pytestmark = pytest.mark.unit


class TestLiteralSqlEscaping:
    def test_apostrophe_in_quoted_literal_is_doubled(self):
        assert SWRLBuiltinRegistry.literal_sql('"O\'Brien"') == "'O''Brien'"

    def test_apostrophe_in_single_quoted_literal_is_doubled(self):
        assert SWRLBuiltinRegistry.literal_sql("'O'Brien'") == "'O''Brien'"

    def test_apostrophe_in_bare_literal_is_doubled(self):
        assert SWRLBuiltinRegistry.literal_sql("O'Brien") == "'O''Brien'"

    def test_injection_shaped_literal_stays_one_string(self):
        assert (
            SWRLBuiltinRegistry.literal_sql('"x\' OR \'1\'=\'1"')
            == "'x'' OR ''1''=''1'"
        )

    def test_numbers_stay_unquoted(self):
        assert SWRLBuiltinRegistry.literal_sql("18") == "18"

    def test_quote_free_literal_is_unchanged(self):
        assert SWRLBuiltinRegistry.literal_sql('"hello"') == "'hello'"


class TestLiteralCypherEscaping:
    def test_double_quote_in_single_quoted_literal_is_escaped(self):
        assert SWRLBuiltinRegistry.literal_cypher("'O\"Brien'") == '"O\\"Brien"'

    def test_double_quote_inside_quoted_literal_is_escaped(self):
        assert SWRLBuiltinRegistry.literal_cypher('"He said "hi""') == '"He said \\"hi\\""'

    def test_backslash_is_escaped(self):
        assert SWRLBuiltinRegistry.literal_cypher("'C:\\path'") == '"C:\\\\path"'

    def test_numbers_stay_unquoted(self):
        assert SWRLBuiltinRegistry.literal_cypher("18") == "18"

    def test_quote_free_literal_is_unchanged(self):
        assert SWRLBuiltinRegistry.literal_cypher('"hello"') == '"hello"'


class TestBuiltinFilterLiteralEscaping:
    def test_builtin_filter_compiles_quoted_literal_with_apostrophe(self):
        filters = SWRLSQLBuiltinFilters().build(
            [{"name": "contains", "args": ["?x", '"O\'Brien"']}],
            {"x": ("t", "c")},
        )
        assert filters == ["t.c LIKE CONCAT('%%', 'O''Brien', '%%')"]

    def test_builtin_filter_does_not_inject_boolean_expression(self):
        filters = SWRLSQLBuiltinFilters().build(
            [{"name": "contains", "args": ["?x", '"x\' OR \'1\'=\'1"']}],
            {"x": ("t", "c")},
        )
        assert filters == ["t.c LIKE CONCAT('%%', 'x'' OR ''1''=''1', '%%')"]
