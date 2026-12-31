"""OntologyParser (#287): a term without rdfs:comment is described by its published definition."""

import pytest

from back.core.w3c.owl import OntologyParser
from tests.fixtures.vocabularies import PROVO_TTL, SKOS_TTL

pytestmark = pytest.mark.unit


def _by_name(rows):
    return {r["name"]: (r["comment"], r["comment_lang"]) for r in rows}


def test_skos_definition_describes_a_class_without_comment():
    assert _by_name(OntologyParser(SKOS_TTL).get_classes())["Concept"] == ("Test: a concept.", "en")


def test_rdfs_comment_wins_over_the_definition():
    broader = _by_name(OntologyParser(SKOS_TTL).get_properties())["broader"]
    assert broader == ("Test: comment wins.", "en")


@pytest.mark.parametrize(
    "name,text",
    [
        ("wasInformedBy", "Test: informed."),  # prov:editorsDefinition
        ("generated", "Test: a generation."),  # prov:sharesDefinitionWith
        ("wasGeneratedBy", "Test: a generation."),  # prov:qualifiedForm
    ],
)
def test_prov_definitions_describe_a_property_without_comment(name, text):
    assert _by_name(OntologyParser(PROVO_TTL).get_properties())[name] == (text, "en")


def test_prov_definition_describes_a_class():
    assert _by_name(OntologyParser(PROVO_TTL).get_classes())["Activity"] == (
        "Test: an activity.",
        "en",
    )


def test_a_term_without_any_description_stays_empty():
    ttl = "@prefix owl: <http://www.w3.org/2002/07/owl#> . <http://x.org/o#A> a owl:Class ."
    assert _by_name(OntologyParser(ttl).get_classes())["A"] == ("", None)
