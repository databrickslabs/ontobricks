"""ClassTermMatcher: Explorer Find term → ontology class IRIs (issue #332)."""

from __future__ import annotations

import pytest

from back.objects.digitaltwin.explorer import ClassTermMatcher

pytestmark = pytest.mark.unit

STUDY = "http://ex.org/onto#Study"
SITE = "http://ex.org/onto#StudySite"
CLASSES = [
    {"uri": STUDY, "name": "Study", "label": "Clinical Study"},
    {"uri": SITE, "name": "StudySite", "label": "Study site"},
    {"uri": "http://ex.org/onto#Person", "name": "Person", "label": "Person"},
]


def _match(term, classes=CLASSES):
    return ClassTermMatcher.class_uris(classes, term)


class TestExactMatching:
    def test_local_name_matches(self):
        assert _match("Study") == [STUDY]

    def test_label_matches(self):
        assert _match("Clinical Study") == [STUDY]

    def test_uri_local_name_matches_without_name_field(self):
        assert _match("Study", [{"uri": STUDY}]) == [STUDY]

    def test_local_name_field_matches(self):
        classes = [{"uri": "http://ex.org/x/c1", "localName": "Trial"}]
        assert _match("trial", classes) == ["http://ex.org/x/c1"]

    @pytest.mark.parametrize("term", ["study", "STUDY", "  sTuDy  "])
    def test_case_and_surrounding_whitespace_are_ignored(self, term):
        assert _match(term) == [STUDY]

    @pytest.mark.parametrize(
        "term",
        ["clinical study", "clinical_study", "clinical-study", "ClinicalStudy", "clinical   study"],
    )
    def test_space_hyphen_and_underscore_are_separators(self, term):
        assert _match(term) == [STUDY]

    def test_study_site_label_and_name_are_equivalent(self):
        assert _match("study_site") == [SITE]


class TestNoFuzzyMatching:
    @pytest.mark.parametrize("term", ["stud", "studies", "a", "Clinical", "Study Sites"])
    def test_partial_or_fuzzy_terms_do_not_match(self, term):
        assert _match(term) == []

    @pytest.mark.parametrize("term", ["", "   ", "_-_", None, 42])
    def test_empty_or_non_string_term_matches_nothing(self, term):
        assert _match(term) == []


class TestSynonyms:
    """``alternate_labels`` match like the name and label do (issue #334)."""

    CUSTOMER = "http://ex.org/onto#Customer"
    CLIENT = "http://ex.org/onto#Client"

    def _customer(self, alternate_labels):
        return {
            "uri": self.CUSTOMER,
            "name": "Customer",
            "alternate_labels": alternate_labels,
        }

    @pytest.mark.parametrize(
        "term", ["Client", "account holder", "ACCOUNT_HOLDER", "AccountHolder"]
    )
    def test_any_synonym_matches(self, term):
        assert _match(term, [self._customer(["Client", "Account Holder"])]) == [self.CUSTOMER]

    @pytest.mark.parametrize("term", ["account", "clients", "Client Account Holder"])
    def test_partial_synonyms_do_not_match(self, term):
        assert _match(term, [self._customer(["Client", "Account Holder"])]) == []

    def test_synonym_and_name_of_different_classes_both_match(self):
        classes = [self._customer(["Client"]), {"uri": self.CLIENT, "name": "Client"}]
        assert _match("client", classes) == [self.CUSTOMER, self.CLIENT]

    @pytest.mark.parametrize("synonyms", [None, [], "Client", 7, {"Client": 1}, [None, 3, ""]])
    def test_malformed_synonyms_are_ignored(self, synonyms):
        classes = [self._customer(synonyms)]
        assert _match("client", classes) == []
        assert _match("c", classes) == []
        assert _match("customer", classes) == [self.CUSTOMER]


class TestMultipleAndDuplicateClasses:
    def test_every_matching_class_is_returned_in_ontology_order(self):
        other = "http://other.org/vocab/Study"
        classes = [*CLASSES, {"uri": other, "name": "Study"}]
        assert _match("study", classes) == [STUDY, other]

    def test_duplicate_class_iris_are_returned_once(self):
        classes = [CLASSES[0], dict(CLASSES[0]), {"uri": f" {STUDY} ", "name": "Study"}]
        assert _match("study", classes) == [STUDY]

    def test_returned_iri_is_the_canonical_class_uri(self):
        classes = [{"uri": "  http://ex.org/onto#Study\n", "label": "Clinical Study"}]
        assert _match("clinical study", classes) == [STUDY]


class TestMalformedOntology:
    @pytest.mark.parametrize("classes", [None, [], ()])
    def test_absent_ontology_matches_nothing(self, classes):
        assert _match("study", classes) == []

    def test_entries_without_a_string_iri_are_skipped(self):
        classes = [
            None,
            "Study",
            {"name": "Study"},
            {"uri": None, "name": "Study"},
            {"uri": 7, "name": "Study"},
            {"uri": "   ", "name": "Study"},
            CLASSES[0],
        ]
        assert _match("study", classes) == [STUDY]

    @pytest.mark.parametrize("label", [None, 3, {"en": "Study"}, ["Study"], ""])
    def test_missing_or_non_string_label_is_ignored(self, label):
        classes = [{"uri": "http://ex.org/onto#Trial", "name": "Trial", "label": label}]
        assert _match("study", classes) == []
        assert _match("trial", classes) == ["http://ex.org/onto#Trial"]


class TestUnicode:
    def test_unicode_label_matches_case_insensitively(self):
        classes = [{"uri": "http://ex.org/onto#Etude", "name": "Etude", "label": "Étude clinique"}]
        assert _match("ÉTUDE CLINIQUE", classes) == ["http://ex.org/onto#Etude"]

    def test_casefold_matches_sharp_s(self):
        classes = [{"uri": "http://ex.org/onto#Strasse", "label": "Straße"}]
        assert _match("STRASSE", classes) == ["http://ex.org/onto#Strasse"]

    def test_composed_and_decomposed_forms_match(self):
        classes = [{"uri": "http://ex.org/onto#Etude", "label": "\u00c9tude"}]
        assert _match("E\u0301tude", classes) == ["http://ex.org/onto#Etude"]

    def test_accents_are_not_stripped(self):
        classes = [{"uri": "http://ex.org/onto#C1", "label": "Étude"}]
        assert _match("etude", classes) == []
