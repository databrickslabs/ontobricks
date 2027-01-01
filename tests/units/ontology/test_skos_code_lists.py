"""Code lists (#364): SKOS concept schemes parsed and serialised as flat lists."""

import pytest

from back.core.errors import ValidationError
from back.core.w3c.skos import SkosCodeListGenerator, SkosCodeListParser
from back.objects.ontology.CodeList import CodeList

PREFIXES = """
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix ex: <http://example.org/codes#> .
"""

SCHEME_TTL = PREFIXES + """
ex:Status a skos:ConceptScheme ;
    skos:prefLabel "Order status"@en ;
    skos:definition "Lifecycle states" .

ex:open a skos:Concept ;
    skos:inScheme ex:Status ;
    skos:prefLabel "Ouvert"@fr, "Open"@en ;
    skos:notation "O" ;
    skos:altLabel "New", "Pending" ;
    skos:definition "Not shipped" .

ex:closed a skos:Concept ;
    skos:inScheme ex:Status ;
    skos:prefLabel "Closed" ;
    skos:broader ex:done .

ex:done a skos:Concept ;
    skos:inScheme ex:Status ;
    skos:prefLabel "Done" .

ex:anonymous a skos:Concept ;
    skos:inScheme ex:Status .

ex:orphan a skos:Concept ;
    skos:prefLabel "Not in any scheme" .

ex:Colours a skos:ConceptScheme ;
    skos:prefLabel "Colours" .

ex:red a skos:Concept ;
    skos:topConceptOf ex:Colours ;
    skos:notation "R1" .
"""


class TestParse:
    def test_keeps_each_scheme_as_a_flat_code_list(self):
        lists, report = SkosCodeListParser.parse(SCHEME_TTL)
        by_label = {entry["label"]: entry for entry in lists}
        assert set(by_label) == {"Order status", "Colours"}
        assert by_label["Order status"]["description"] == "Lifecycle states"
        assert report == {"code_lists": 2, "concepts": 4, "skipped_concepts": 1}

    def test_prefers_untagged_then_english_labels(self):
        lists, _ = SkosCodeListParser.parse(SCHEME_TTL)
        status = next(e for e in lists if e["label"] == "Order status")
        open_concept = next(c for c in status["concepts"] if c["uri"].endswith("#open"))
        assert open_concept["label"] == "Open"
        assert open_concept["notation"] == "O"
        assert open_concept["altLabels"] == ["New", "Pending"]
        assert open_concept["definition"] == "Not shipped"

    def test_keeps_broader_links_without_a_hierarchy(self):
        lists, _ = SkosCodeListParser.parse(SCHEME_TTL)
        status = next(e for e in lists if e["label"] == "Order status")
        closed = next(c for c in status["concepts"] if c["uri"].endswith("#closed"))
        assert closed["broader"] == ["http://example.org/codes#done"]

    def test_uses_top_concept_of_as_membership(self):
        lists, _ = SkosCodeListParser.parse(SCHEME_TTL)
        colours = next(e for e in lists if e["label"] == "Colours")
        assert [c["notation"] for c in colours["concepts"]] == ["R1"]
        assert colours["concepts"][0]["label"] == ""

    def test_ignores_concepts_outside_any_scheme(self):
        lists, _ = SkosCodeListParser.parse(SCHEME_TTL)
        labels = {c["label"] for entry in lists for c in entry["concepts"]}
        assert "Not in any scheme" not in labels

    def test_output_is_valid_for_the_code_list_model(self):
        lists, _ = SkosCodeListParser.parse(SCHEME_TTL)
        CodeList.validate([CodeList.normalize(entry) for entry in lists])

    def test_rejects_invalid_content(self):
        with pytest.raises(ValidationError, match="Invalid SKOS"):
            SkosCodeListParser.parse("this is not turtle <<<")

    def test_rejects_unknown_format(self):
        with pytest.raises(ValidationError, match="Unsupported SKOS format"):
            SkosCodeListParser.parse(SCHEME_TTL, fmt="csv")

    def test_empty_document_yields_no_lists(self):
        assert SkosCodeListParser.parse(PREFIXES) == ([], {
            "code_lists": 0,
            "concepts": 0,
            "skipped_concepts": 0,
        })


def _canonical(lists):
    """Normalise and sort concepts by URI: the parser order, not the authored one."""
    out = []
    for entry in lists:
        item = CodeList.normalize(entry)
        item["concepts"] = sorted(item["concepts"], key=lambda c: c["uri"])
        out.append(item)
    return out


class TestGenerate:
    BASE = "http://test.org/ontology#"

    def _lists(self):
        return [
            CodeList.normalize(
                {
                    "label": "Order status",
                    "description": "Lifecycle states",
                    "concepts": [
                        {
                            "label": "Open",
                            "notation": "O",
                            "altLabels": ["New"],
                            "definition": "Not shipped",
                        },
                        {
                            "label": "Closed",
                            "broader": ["http://test.org/ontology#CodeList/Order_status/O"],
                        },
                    ],
                },
                base_uri=self.BASE,
            )
        ]

    def test_round_trip_is_stable(self):
        lists = self._lists()
        text = SkosCodeListGenerator.generate(lists)
        parsed, report = SkosCodeListParser.parse(text)
        assert report["skipped_concepts"] == 0
        assert _canonical(parsed) == _canonical(lists)

    def test_round_trip_through_rdf_xml(self):
        lists = self._lists()
        text = SkosCodeListGenerator.generate(lists, fmt="xml")
        parsed, _ = SkosCodeListParser.parse(text, fmt="xml")
        assert _canonical(parsed) == _canonical(lists)

    def test_second_round_trip_is_byte_identical(self):
        first = SkosCodeListGenerator.generate(self._lists())
        parsed, _ = SkosCodeListParser.parse(first)
        normalized = [CodeList.normalize(entry) for entry in parsed]
        assert SkosCodeListGenerator.generate(normalized) == first

    def test_broader_links_are_preserved(self):
        text = SkosCodeListGenerator.generate(self._lists())
        assert "broader" in text
        parsed, _ = SkosCodeListParser.parse(text)
        closed = next(c for c in parsed[0]["concepts"] if c["label"] == "Closed")
        assert closed["broader"] == [self.BASE + "CodeList/Order_status/O"]

    def test_top_concepts_are_linked_from_the_scheme(self):
        text = SkosCodeListGenerator.generate(self._lists())
        assert "hasTopConcept" in text

    def test_rejects_unknown_format(self):
        with pytest.raises(ValidationError, match="Unsupported SKOS format"):
            SkosCodeListGenerator.generate(self._lists(), fmt="csv")
