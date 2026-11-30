"""``shorten_ontology_iris``: full ontology IRIs in a rule become ``:name``.

The regression case is a removal written with ``<…#name>``: the rule compiler
resolves ``:name`` to the data namespace (``base/``) that the R2RML generator
writes, while the ``#`` IRI matches no stored triple.
"""

import re

from back.core.reasoning.rules.SparqlConstructCompiler import SparqlConstructCompiler
from back.core.reasoning.rules.SparqlUpdateCompiler import SparqlUpdateCompiler
from back.core.reasoning.rules.rule_iris import shorten_ontology_iris
from back.core.reasoning.shacl_rules.rule_uri_map import build_uri_map

BASE = "https://databricks-ontology.com/Cust360Auto#"
NAMES = ["Customer", "Contract", "Meter", "VIP", "owns", "hascontract", "hasmeter", "status"]

_ONTO = {
    "base_uri": BASE,
    "classes": [
        {"name": "Customer", "uri": BASE + "Customer", "dataProperties": []},
        {"name": "Contract", "uri": BASE + "Contract",
         "dataProperties": [{"name": "status"}]},
        {"name": "Meter", "uri": BASE + "Meter", "dataProperties": []},
    ],
    "properties": [
        {"name": "owns", "uri": BASE + "owns", "domain": "Customer", "range": "Meter"},
        {"name": "hascontract", "uri": BASE + "hascontract",
         "domain": "Customer", "range": "Contract"},
        {"name": "hasmeter", "uri": BASE + "hasmeter", "domain": "Contract", "range": "Meter"},
    ],
}

_FULL_REMOVAL = (
    "DELETE { ?customer <https://databricks-ontology.com/Cust360Auto#owns> ?meter . }\n"
    "WHERE { ?customer <https://databricks-ontology.com/Cust360Auto#hascontract> ?contract .\n"
    '?contract <https://databricks-ontology.com/Cust360Auto#status> "terminated" .\n'
    "?contract <https://databricks-ontology.com/Cust360Auto#hasmeter> ?meter .\n"
    "?customer <https://databricks-ontology.com/Cust360Auto#owns> ?meter . }"
)
_PREFIXED_REMOVAL = (
    "DELETE { ?customer :owns ?meter . }\n"
    "WHERE { ?customer :hascontract ?contract .\n"
    '?contract :status "terminated" .\n'
    "?contract :hasmeter ?meter .\n"
    "?customer :owns ?meter . }"
)


def _predicates(sql: str) -> set:
    return set(re.findall(r"https?://[^'\"\s]+", sql))


def _removal_sql(query: str) -> str:
    uri_map = build_uri_map(_ONTO)
    return SparqlUpdateCompiler(base_uri=BASE, uri_map=uri_map, dialect="spark").compile_removal(
        query, "triples"
    )


def test_full_ontology_iris_become_prefixed_names():
    assert shorten_ontology_iris(_FULL_REMOVAL, BASE, NAMES) == _PREFIXED_REMOVAL


def test_slash_separator_in_the_iri_is_shortened_too():
    query = "CONSTRUCT { ?c a <https://databricks-ontology.com/Cust360Auto/VIP> } WHERE { ?c a :Customer }"
    assert shorten_ontology_iris(query, BASE, NAMES) == (
        "CONSTRUCT { ?c a :VIP } WHERE { ?c a :Customer }"
    )


def test_lookup_of_the_local_name_is_case_insensitive():
    query = "CONSTRUCT { ?c a <https://databricks-ontology.com/Cust360Auto#vip> } WHERE { ?c a :Customer }"
    assert shorten_ontology_iris(query, BASE, NAMES) == "CONSTRUCT { ?c a :vip } WHERE { ?c a :Customer }"


def test_no_space_is_inserted_after_a_word_character():
    # ``a<…#Customer>`` must not turn into the prefixed name ``a:Customer``.
    query = "CONSTRUCT { ?c a :VIP } WHERE { ?c a<https://databricks-ontology.com/Cust360Auto#Customer> }"
    assert shorten_ontology_iris(query, BASE, NAMES) == (
        "CONSTRUCT { ?c a :VIP } WHERE { ?c a :Customer }"
    )


def test_unknown_iris_literals_and_comparisons_are_left_alone():
    query = (
        'DELETE { ?c :owns ?m } WHERE { ?c :status "<https://databricks-ontology.com/Cust360Auto#owns>" ; '
        "<https://databricks-ontology.com/Cust360Auto#unknownProp> ?x . "
        "?c :owns ?m . FILTER(?x<5 && ?x > 1) }"
    )
    assert shorten_ontology_iris(query, BASE, NAMES) == query


def test_other_namespaces_are_left_alone():
    query = "CONSTRUCT { ?c a <http://other.org/Cust360Auto#owns> } WHERE { ?c a :Customer }"
    assert shorten_ontology_iris(query, BASE, NAMES) == query


def test_no_base_uri_or_no_names_returns_the_query_unchanged():
    assert shorten_ontology_iris(_FULL_REMOVAL, "", NAMES) == _FULL_REMOVAL
    assert shorten_ontology_iris(_FULL_REMOVAL, BASE, []) == _FULL_REMOVAL


def test_shortened_removal_matches_the_data_namespace_the_full_iri_missed():
    # The R2RML generator writes predicates under ``base/``; the full IRI with
    # ``#`` matches none of them, so the shortened form must be the one used.
    full = _predicates(_removal_sql(_FULL_REMOVAL))
    shortened = _predicates(_removal_sql(shorten_ontology_iris(_FULL_REMOVAL, BASE, NAMES)))
    data_ns = "https://databricks-ontology.com/Cust360Auto/"
    assert full and all(p.startswith(BASE) for p in full)
    assert shortened == {data_ns + n for n in ("owns", "hascontract", "status", "hasmeter")}


def test_shortened_construct_resolves_to_the_data_namespace():
    query = (
        "CONSTRUCT { ?c :owns ?m } WHERE { ?c a :Customer . ?c :hascontract ?k . "
        "?k :hasmeter ?m }"
    )
    full = (
        "CONSTRUCT { ?c <https://databricks-ontology.com/Cust360Auto#owns> ?m } WHERE { "
        "?c a :Customer . ?c <https://databricks-ontology.com/Cust360Auto#hascontract> ?k . "
        "?k <https://databricks-ontology.com/Cust360Auto#hasmeter> ?m }"
    )
    uri_map = build_uri_map(_ONTO)
    compiler = SparqlConstructCompiler(base_uri=BASE, uri_map=uri_map, dialect="spark")
    shortened_sql = compiler.compile(shorten_ontology_iris(full, BASE, NAMES), "triples")
    assert shortened_sql == compiler.compile(query, "triples")
    # Predicates use the data namespace; class objects of rdf:type keep ``#``.
    assert "Cust360Auto#owns" not in shortened_sql
    assert "https://databricks-ontology.com/Cust360Auto/owns" in shortened_sql
    assert "https://databricks-ontology.com/Cust360Auto/hascontract" in shortened_sql
