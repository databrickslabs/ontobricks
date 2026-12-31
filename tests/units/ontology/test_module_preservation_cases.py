"""Check the golden module cases (#378) before any extraction code uses them."""

import pytest
from rdflib import OWL, Graph, URIRef

from tests.fixtures.module_preservation import (
    entailed,
    instance_cases,
    lost_entailments,
    ontology_turtle,
    schema_cases,
)

pytestmark = pytest.mark.unit

SCHEMA = schema_cases()
INSTANCE = instance_cases()
ALL = SCHEMA + INSTANCE
# A one-hop slice happens to be enough for these.
ONE_HOP_IS_ENOUGH = {
    "equivalence_from_mutual_subclass",
    "asserted_inverse",
    "unrelated_terms",
}


def _ids(cases):
    return [c.id for c in cases]


def _one_hop(case) -> str:
    """The naive slice: only the triples whose subject is in the signature."""
    full = Graph().parse(data=ontology_turtle(), format="turtle")
    out = Graph()
    for iri in case.signature:
        for triple in full.triples((URIRef(iri), None, None)):
            out.add(triple)
    return out.serialize(format="turtle")


def _without_inverse() -> str:
    graph = Graph().parse(data=ontology_turtle(), format="turtle")
    graph.remove((None, OWL.inverseOf, None))
    return graph.serialize(format="turtle")


@pytest.mark.parametrize("case", ALL, ids=_ids(ALL))
def test_full_ontology_entails_exactly_the_expected_statements(case):
    assert entailed(ontology_turtle(), case) == case.expected


@pytest.mark.parametrize("case", ALL, ids=_ids(ALL))
def test_one_hop_slice_loses_entailments(case):
    lost = lost_entailments(_one_hop(case), case)
    assert bool(lost) == (case.id not in ONE_HOP_IS_ENOUGH)


def test_dropped_asserted_axiom_is_reported():
    case = next(c for c in SCHEMA if c.id == "asserted_inverse")
    assert lost_entailments(_without_inverse(), case) == case.expected


@pytest.mark.parametrize("case", INSTANCE, ids=_ids(INSTANCE))
def test_lost_inverse_shows_only_with_instances(case):
    """OWL 2 RL has no schema rule for inverses, so the schema looks unchanged."""
    module = _without_inverse()
    schema_only = type(case)(case.id, case.signature, frozenset())
    assert entailed(module, schema_only) == entailed(ontology_turtle(), schema_only)
    assert lost_entailments(module, case) == case.expected
