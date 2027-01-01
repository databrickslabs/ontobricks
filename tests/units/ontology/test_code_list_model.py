"""Code lists (#364): pure model helpers — normalise, validate, edit."""

import pytest

from back.core.errors import ValidationError
from back.objects.ontology.CodeList import CodeList

BASE = "http://test.org/ontology#"


def _list(uri=None, label="Order status", concepts=None):
    return {
        "uri": uri or BASE + "CodeList/Order_status",
        "label": label,
        "description": "",
        "concepts": concepts
        if concepts is not None
        else [
            {
                "uri": BASE + "CodeList/Order_status/open",
                "label": "Open",
                "notation": "O",
                "altLabels": [],
                "definition": "",
                "broader": [],
            }
        ],
    }


class TestNormalize:
    def test_mints_scheme_and_concept_uris_from_base(self):
        raw = {
            "label": "Order status",
            "concepts": [{"label": "Open", "notation": "O"}],
        }
        out = CodeList.normalize(raw, base_uri=BASE)
        assert out["uri"] == BASE + "CodeList/Order_status"
        assert out["concepts"][0]["uri"] == BASE + "CodeList/Order_status/O"

    def test_minted_concept_uris_stay_unique_within_a_list(self):
        raw = {
            "label": "Sizes",
            "concepts": [
                {"label": "Small", "notation": "S"},
                {"label": "Small again", "notation": "S"},
            ],
        }
        uris = [c["uri"] for c in CodeList.normalize(raw, base_uri=BASE)["concepts"]]
        assert uris[0] != uris[1]
        assert uris[1].endswith("/S_2")

    def test_base_without_separator_gets_a_hash_like_the_classes(self):
        # Same namespace as the ontology's classes (issue #364 bug report):
        # https://e2e.test/Cust360Auto#Contract and ...#CodeList/Contract_Status
        out = CodeList.normalize({"label": "Contract Status"}, base_uri="https://e2e.test/Cust360Auto")
        assert out["uri"] == "https://e2e.test/Cust360Auto#CodeList/Contract_Status"
        assert out["concepts"] == []

    def test_concepts_of_a_minted_list_share_the_hash_namespace(self):
        raw = {
            "label": "Contract Status",
            "concepts": [{"label": "Active", "notation": "A"}],
        }
        out = CodeList.normalize(raw, base_uri="https://e2e.test/Cust360Auto")
        assert out["concepts"][0]["uri"] == "https://e2e.test/Cust360Auto#CodeList/Contract_Status/A"

    def test_strips_text_and_drops_empty_and_duplicate_alt_labels(self):
        raw = {
            "uri": BASE + "CodeList/x",
            "label": "  X  ",
            "concepts": [
                {
                    "uri": BASE + "CodeList/x/a",
                    "label": " A ",
                    "altLabels": ["alt", "", " alt ", "other"],
                }
            ],
        }
        out = CodeList.normalize(raw)
        assert out["label"] == "X"
        concept = out["concepts"][0]
        assert concept["label"] == "A"
        assert concept["altLabels"] == ["alt", "other"]
        assert concept["broader"] == []
        assert concept["notation"] == ""

    def test_keeps_explicit_uris(self):
        out = CodeList.normalize(_list(), base_uri=BASE)
        assert out["uri"] == BASE + "CodeList/Order_status"

    def test_rejects_non_object(self):
        with pytest.raises(ValidationError):
            CodeList.normalize("nope")

    def test_rejects_minting_without_base_or_label(self):
        with pytest.raises(ValidationError):
            CodeList.normalize({"label": "Order"})
        with pytest.raises(ValidationError):
            CodeList.normalize({"label": "!!!"}, base_uri=BASE)


class TestValidate:
    def test_accepts_a_valid_list(self):
        CodeList.validate([_list()])

    def test_accepts_no_lists(self):
        CodeList.validate([])

    def test_rejects_missing_label(self):
        with pytest.raises(ValidationError, match="label"):
            CodeList.validate([_list(label="")])

    def test_rejects_non_http_scheme_uri(self):
        with pytest.raises(ValidationError, match="http"):
            CodeList.validate([_list(uri="urn:x:status")])

    def test_rejects_duplicate_scheme_uri(self):
        with pytest.raises(ValidationError, match="Duplicate code list"):
            CodeList.validate([_list(), _list()])

    def test_rejects_duplicate_concept_uri(self):
        concept = {"uri": BASE + "CodeList/Order_status/open", "label": "Open"}
        with pytest.raises(ValidationError, match="duplicate concept"):
            CodeList.validate([_list(concepts=[concept, dict(concept)])])

    def test_rejects_concept_without_label_or_notation(self):
        concept = {"uri": BASE + "CodeList/Order_status/blank", "label": " "}
        with pytest.raises(ValidationError, match="label or a notation"):
            CodeList.validate([_list(concepts=[concept])])

    def test_accepts_concept_with_notation_only(self):
        concept = {"uri": BASE + "CodeList/Order_status/o", "notation": "O"}
        CodeList.validate([_list(concepts=[concept])])


class TestEditing:
    def test_find_returns_the_list_or_none(self):
        lists = [_list()]
        assert CodeList.find(lists, BASE + "CodeList/Order_status")["label"] == "Order status"
        assert CodeList.find(lists, BASE + "CodeList/missing") is None

    def test_upsert_appends_then_replaces_by_uri(self):
        lists = CodeList.upsert([], _list())
        renamed = _list(label="Statuses")
        updated = CodeList.upsert(lists, renamed)
        assert len(updated) == 1
        assert updated[0]["label"] == "Statuses"

    def test_upsert_does_not_mutate_its_input(self):
        original = [_list()]
        CodeList.upsert(original, _list(label="Statuses"))
        assert original[0]["label"] == "Order status"

    def test_remove_drops_only_the_matching_list(self):
        other = _list(uri=BASE + "CodeList/Colours", label="Colours")
        remaining = CodeList.remove([_list(), other], BASE + "CodeList/Order_status")
        assert [entry["label"] for entry in remaining] == ["Colours"]

    def test_remove_unknown_uri_is_a_no_op(self):
        lists = [_list()]
        assert CodeList.remove(lists, BASE + "CodeList/missing") == lists
