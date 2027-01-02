"""One relationship used on several source/target pairs (#286)."""

import pytest

from back.core.w3c.PropertyUsages import PropertyUsages

pytestmark = pytest.mark.unit

DOC = {"domain": "Document", "range": "Person"}
DATA = {"domain": "Dataset", "range": "Agent"}


def _prop(*pairs, **extra):
    first = pairs[0] if pairs else {"domain": "", "range": ""}
    prop = {"name": "creator", "uri": "http://purl.org/dc/terms/creator", **first, **extra}
    if len(pairs) > 1:
        prop["usages"] = [dict(p) for p in pairs]
    return prop


def test_single_pair_property_has_one_usage_and_no_usages_field():
    prop = _prop(DOC)
    assert PropertyUsages.pairs(prop) == [DOC]
    PropertyUsages.normalize(prop)
    assert "usages" not in prop


def test_property_without_endpoints_has_no_usage():
    assert PropertyUsages.pairs(_prop()) == []


def test_add_keeps_the_first_pair_as_domain_and_range():
    prop = _prop(DOC)
    assert PropertyUsages.add(prop, "Dataset", "Agent") is True
    assert PropertyUsages.pairs(prop) == [DOC, DATA]
    assert (prop["domain"], prop["range"]) == ("Document", "Person")


def test_add_to_a_property_without_endpoints_fills_them():
    prop = _prop()
    assert PropertyUsages.add(prop, "Dataset", "Agent") is True
    assert (prop["domain"], prop["range"]) == ("Dataset", "Agent")
    assert "usages" not in prop


def test_same_pair_twice_is_refused():
    prop = _prop(DOC, DATA)
    assert PropertyUsages.add(prop, "Dataset", "Agent") is False
    assert PropertyUsages.pairs(prop) == [DOC, DATA]


def test_normalize_follows_an_edited_first_pair_and_drops_duplicates():
    """Code that only knows domain/range edits the first pair."""
    prop = _prop(DOC, DATA)
    prop["domain"] = "Report"
    PropertyUsages.normalize(prop)
    assert PropertyUsages.pairs(prop) == [{"domain": "Report", "range": "Person"}, DATA]
    prop.update(DATA)
    PropertyUsages.normalize(prop)
    assert PropertyUsages.pairs(prop) == [DATA]
    assert "usages" not in prop


def test_rename_class_reaches_every_pair():
    prop = _prop(DOC, DATA, {"domain": "Dataset", "range": "Person"})
    PropertyUsages.rename_class(prop, "Dataset", "Table")
    assert PropertyUsages.pairs(prop) == [
        DOC, {"domain": "Table", "range": "Agent"}, {"domain": "Table", "range": "Person"},
    ]


def test_remove_class_drops_its_pairs_and_promotes_the_next_one():
    prop = _prop(DOC, DATA)
    PropertyUsages.remove_class(prop, "Document")
    assert PropertyUsages.pairs(prop) == [DATA]
    assert (prop["domain"], prop["range"]) == ("Dataset", "Agent")


def test_expand_yields_one_single_pair_copy_per_usage():
    prop = _prop(DOC, DATA)
    rows = PropertyUsages.expand([prop, {"name": "x", "domain": "A", "range": "B"}])
    assert [(r["name"], r["domain"], r["range"]) for r in rows] == [
        ("creator", "Document", "Person"), ("creator", "Dataset", "Agent"), ("x", "A", "B"),
    ]
    assert all("usages" not in r for r in rows)
    assert len(prop["usages"]) == 2, "the source property is not changed"
