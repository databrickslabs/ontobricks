"""Parallel rule execution must match running the rules one by one.

Both engines run several read-only rules on a thread pool and fold the results
back in rule order. Running the rules together must therefore give the same
per-rule details (order, status, counts) as running each rule alone, which uses
the sequential path, and one failing rule must not affect the others.
"""

from unittest.mock import MagicMock

# Importing the package root first avoids a pre-existing circular import
# between ``back.core.reasoning`` and ``back.core.w3c`` (see test_shacl_rule_engine).
import back.objects  # noqa: F401
from back.core.reasoning.rules.SPARQLRuleEngine import SPARQLRuleEngine
from back.core.reasoning.shacl_rules import ShaclRuleEngine

PFX = "PREFIX : <http://ex.org/onto#>\n"
ONTO_SPARQL = {"base_uri": "http://ex.org/onto#", "classes": [], "properties": []}
ROW = {"s": "http://ex.org/onto#c1", "p": "http://ex.org/onto#p", "o": "http://ex.org/onto#o"}


class _SparqlStore:
    query_dialect = ""

    def sql_flavor(self):
        return "spark"

    def sql_table_reference(self, name):
        return name

    def execute_query(self, sql):
        return [ROW]


def _construct(name: str, cls: str) -> dict:
    return {
        "name": name,
        "query": PFX + f"CONSTRUCT {{ ?c a :{cls} }} WHERE {{ ?c a :Customer . ?c :balance ?b }}",
    }


def _details(result) -> list[tuple]:
    return [(d["name"], d["status"], d["inferred"], d["removed"]) for d in result.stats["rule_details"]]


def test_parallel_sparql_constructs_match_one_by_one_runs():
    broken = {
        "name": "broken",
        "query": PFX + "CONSTRUCT { ?c a :VIP } WHERE { ?c a :Customer . SERVICE <http://x> { ?c ?p ?o } }",
    }
    rules = [_construct(f"r{i}", f"VIP{i}") for i in range(4)] + [broken]
    store = _SparqlStore()

    alone = [
        _details(SPARQLRuleEngine().execute_rules([rule], store, "triples", ONTO_SPARQL))[0]
        for rule in rules
    ]

    # The race between concurrent parses is timing-dependent: repeat the run.
    for _ in range(5):
        together = SPARQLRuleEngine().execute_rules(rules, store, "triples", ONTO_SPARQL)
        assert _details(together) == alone
        assert [t.rule_name for t in together.inferred_triples] == ["r0", "r1", "r2", "r3"]
        assert together.violations and together.violations[0].rule_name == "broken"


# -- SHACL (IF-THEN) ----------------------------------------------------------

SHACL_ONTOLOGY = {
    "base_uri": "http://ex.org",
    "classes": [{"name": "Customer"}, {"name": "Claim"}, {"name": "Contract"}, {"name": "HighValue"}],
    "properties": [
        {"name": "hasClaim"},
        {"name": "hasContract"},
        {"name": "status"},
    ],
}

SHACL_RULES = [
    {
        "name": "property_chain",
        "antecedent": "Customer(?x) \u2227 hasClaim(?x, ?y) \u2227 Claim(?y)",
        "consequent": "hasContract(?x, ?z)",
    },
    {
        "name": "negation",
        "antecedent": "Customer(?x) \u2227 not(hasContract(?x, ?z))",
        "consequent": "HighValue(?x)",
    },
    {
        "name": "string_builtin",
        "antecedent": (
            'Customer(?x) \u2227 Contract(?z) \u2227 hasContract(?x, ?z) '
            '\u2227 status(?z, ?st) \u2227 builtin:contains(?st, "active")'
        ),
        "consequent": "HighValue(?x)",
    },
]


def _shacl_store():
    store = MagicMock()
    store.sql_table_reference.side_effect = lambda t: t
    store.query_dialect = ""
    store.execute_query.return_value = [
        {"subject": "http://ex.org/e1", "predicate": "http://ex.org/hasContract", "object": ""}
    ]
    return store


def test_parallel_shacl_rules_match_one_by_one_runs():
    together = ShaclRuleEngine(ontology=SHACL_ONTOLOGY).execute_rules(
        SHACL_RULES, _shacl_store(), "triples"
    )
    alone = [
        _details(ShaclRuleEngine(ontology=SHACL_ONTOLOGY).execute_rules([rule], _shacl_store(), "triples"))[0]
        for rule in SHACL_RULES
    ]

    assert _details(together) == alone
    assert [d[0] for d in _details(together)] == [r["name"] for r in SHACL_RULES]
    assert all(d[1] == "ok" for d in _details(together))
