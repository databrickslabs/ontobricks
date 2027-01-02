"""Business terms of the glossary: URIs, required fields, attributes and links."""

import copy

import pytest

from back.core.errors import ValidationError
from back.objects.semantic import Glossary

pytestmark = pytest.mark.unit

G = "https://x.org#Glossary/Sales"


def term(name, **over):
    return Glossary.normalize_term(
        {"uri": f"{G}/{name}", "label": name, "definition": f"About {name}", **over}, G
    )


def by_uri(terms):
    return {t["uri"]: t for t in terms}


def test_uris_are_minted_and_never_collide():
    assert Glossary.normalize_glossary({"label": "Sales"}, "https://x.org")["uri"] == G
    first = Glossary.normalize_term({"label": "Key account"}, G)
    second = Glossary.normalize_term({"label": "Key account"}, G, used={first["uri"]})
    assert first["uri"] == f"{G}/Key_account"
    assert second["uri"] == f"{G}/Key_account_2"


def test_existing_uris_survive_a_rename():
    glossary = Glossary.normalize_glossary({"uri": G, "label": "Renamed"}, "https://y.org")
    assert glossary["uri"] == G
    assert term("Customer", label="Client")["uri"] == f"{G}/Customer"


@pytest.mark.parametrize("raw", [{"label": "Customer"}, {"uri": f"{G}/c", "definition": "Buyer"}])
def test_label_and_description_are_required_by_hand(raw):
    with pytest.raises(ValidationError):
        Glossary.validate_term(Glossary.normalize_term(raw, G))


def test_a_complete_term_is_valid_by_hand():
    Glossary.validate_term(term("Customer"))


@pytest.mark.parametrize("over", [{"uri": "urn:x:customer"}, {"status": "published"}])
def test_bad_uri_or_status_is_refused(over):
    with pytest.raises(ValidationError):
        term("Customer", **over)


@pytest.mark.parametrize("field", ["altLabels", "broader", "related", "attributes"])
@pytest.mark.parametrize("value", ["Client", 3])
def test_list_fields_must_be_lists(field, value):
    with pytest.raises(ValidationError, match="list"):
        term("Customer", **{field: value})


def test_attributes_get_a_name_and_a_uri():
    found = term("Customer", attributes=[{"label": "Birth date", "datatype": "date"}])
    assert found["attributes"] == [{
        "uri": f"{G}/Customer/attribute/Birth_date", "name": "Birth_date",
        "label": "Birth date", "description": "", "datatype": "date",
    }]


def test_duplicate_attribute_names_are_refused():
    with pytest.raises(ValidationError, match="email"):
        term("Customer", attributes=[{"label": "Email"}, {"label": "email"}])


def test_new_attribute_never_takes_the_uri_of_a_renamed_one():
    renamed = {"uri": f"{G}/Customer/attribute/Email", "name": "Mail", "label": "Mail"}
    found = term("Customer", attributes=[{"label": "Email"}, renamed])
    assert [a["uri"] for a in found["attributes"]] == [
        f"{G}/Customer/attribute/Email_2",
        f"{G}/Customer/attribute/Email",
    ]


def test_links_read_the_same_from_both_sides():
    terms = [
        term("Party"),
        term("Customer", broader=[f"{G}/Party"], related=[f"{G}/Order"]),
        term("Order"),
    ]
    before = copy.deepcopy(terms)
    views = by_uri(Glossary.with_links(terms))
    assert views[f"{G}/Party"]["narrower"] == [f"{G}/Customer"]
    assert views[f"{G}/Order"]["related"] == [f"{G}/Customer"]
    assert terms == before


def test_removing_a_related_link_from_the_other_side():
    terms = [term("Customer", related=[f"{G}/Order"]), term("Order")]
    changed = by_uri(Glossary.apply_edit(terms, term("Order", related=[])))
    assert changed[f"{G}/Customer"]["related"] == []


def test_editing_narrower_updates_the_children():
    terms = [term("Party"), term("Customer", broader=[f"{G}/Party"]), term("Supplier")]
    changed = by_uri(Glossary.apply_edit(terms, term("Party"), narrower=[f"{G}/Supplier"]))
    assert changed[f"{G}/Customer"]["broader"] == []
    assert changed[f"{G}/Supplier"]["broader"] == [f"{G}/Party"]


def test_edit_returns_only_what_changed_with_the_edited_term_first():
    terms = [term("Customer", broader=[f"{G}/Party"]), term("Order"), term("Party")]
    edited = term("Party", definition="Any person or company")
    assert Glossary.apply_edit(terms, edited) == [edited]
    written = Glossary.apply_edit(terms, edited, narrower=[])
    assert [t["uri"] for t in written] == [f"{G}/Party", f"{G}/Customer"]


def test_cycles_and_self_links_are_refused():
    terms = [term("A", broader=[f"{G}/B"]), term("B")]
    with pytest.raises(ValidationError, match="A > B > A|B > A > B"):
        Glossary.apply_edit(terms, term("B", broader=[f"{G}/A"]))
    with pytest.raises(ValidationError, match="itself"):
        Glossary.apply_edit(terms, term("B", related=[f"{G}/B"]))


def test_a_shared_ancestor_is_not_a_cycle():
    Glossary.check_cycles([
        term("A", broader=[f"{G}/B", f"{G}/C"]),
        term("B", broader=[f"{G}/D"]),
        term("C", broader=[f"{G}/D"]),
        term("D"),
    ])
