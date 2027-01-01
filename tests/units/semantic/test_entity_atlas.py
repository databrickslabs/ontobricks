"""EntityAtlas: the entities of every context, grouped by concept."""

import json

import pytest

from back.objects.semantic import EntityAtlas

pytestmark = pytest.mark.unit


def _ctx(name, *classes, version="1", status="PUBLISHED"):
    return {"name": name, "version": version, "status": status, "ontology": {"classes": list(classes)}}


def _cls(name, *attributes, ctx="x", **extra):
    return {
        "name": name,
        "uri": f"http://{ctx}#{name}",
        "dataProperties": [{"name": a} for a in attributes],
        **extra,
    }


def _only(atlas):
    assert len(atlas["entities"]) == 1
    return atlas["entities"][0]


def test_entity_of_one_context_is_unique():
    entity = _only(EntityAtlas.build([_ctx("sales", _cls("Order", "id"))]))
    assert (entity["kind"], entity["contexts"]) == ("unique", ["sales"])


def test_same_name_without_any_tie_is_a_homonym():
    atlas = EntityAtlas.build(
        [_ctx("sales", _cls("Customer", ctx="s")), _ctx("crm", _cls("Customer", ctx="c"))]
    )
    assert _only(atlas)["kind"] == "homonym"
    assert atlas["summary"] == {"contexts": 2, "entities": 1, "shared": 0, "partial": 0, "homonym": 1, "unique": 0}


@pytest.mark.parametrize(
    "extra",
    [
        {"importedFrom": {"domain": "crm", "version": "1"}},
        {"importedFrom": {"domain": "crm", "version": "1"}, "reference": True},
        {"bridges": [{"target_domain": "crm", "target_class_name": "Customer"}]},
        {"uri": "http://c#Customer"},
    ],
    ids=["copy", "link", "bridge", "same-iri"],
)
def test_tied_definitions_are_shared(extra):
    atlas = EntityAtlas.build(
        [_ctx("sales", _cls("Customer", ctx="s", **extra)), _ctx("crm", _cls("Customer", ctx="c"))]
    )
    assert _only(atlas)["kind"] == "shared"


def test_bridge_to_another_entity_is_not_a_tie():
    bridge = {"bridges": [{"target_domain": "crm", "target_class_name": "Account"}]}
    atlas = EntityAtlas.build(
        [_ctx("sales", _cls("Customer", ctx="s", **bridge)), _ctx("crm", _cls("Customer", ctx="c"))]
    )
    assert _only(atlas)["kind"] == "homonym"


def test_one_untied_context_makes_it_partly_shared():
    copied = {"importedFrom": {"domain": "crm"}}
    atlas = EntityAtlas.build(
        [
            _ctx("crm", _cls("Customer", ctx="c")),
            _ctx("sales", _cls("Customer", ctx="s", **copied)),
            _ctx("legacy", _cls("Customer", ctx="l")),
        ]
    )
    assert _only(atlas)["kind"] == "partial"
    assert _only(atlas)["definitions"] == [["crm", "sales"], ["legacy"]]


def test_names_ignore_case_and_separators_but_keep_other_alphabets_apart():
    atlas = EntityAtlas.build(
        [_ctx("a", _cls("Order_Item"), _cls("顧客")), _ctx("b", _cls("orderItem"), _cls("注文"))]
    )
    assert [len(e["contexts"]) for e in atlas["entities"]] == [2, 1, 1]


def test_attributes_list_the_contexts_that_declare_them_most_common_first():
    atlas = EntityAtlas.build(
        [_ctx("a", _cls("Order", "zip", "order_id")), _ctx("b", _cls("Order", "orderId"))]
    )
    assert _only(atlas)["attributes"] == [
        {"name": "order_id", "contexts": ["a", "b"]},
        {"name": "zip", "contexts": ["a"]},
    ]


def test_the_definition_speaks_for_the_entity_and_most_used_come_first():
    linked = _cls("Customer", reference=True, importedFrom={"domain": "crm", "version": "3"})
    atlas = EntityAtlas.build(
        [
            _ctx("billing", _cls("Alpha"), linked),
            _ctx("crm", _cls("Customer", label="Client", description="Who buys", emoji="🧑")),
        ]
    )
    first = atlas["entities"][0]
    assert (first["label"], first["description"], first["emoji"]) == ("Client", "Who buys", "🧑")
    roles = {o["context"]: o["role"] for o in first["occurrences"]}
    assert roles == {"billing": "linked", "crm": "defined"}
    assert first["occurrences"][0]["origin"] == {"context": "crm", "version": "3"}


def test_hidden_contexts_are_never_named():
    cls = _cls(
        "Customer",
        importedFrom={"domain": "secret", "version": "1", "uri": "http://secret#Customer"},
        bridges=[{"target_domain": "secret", "target_class_name": "Person"}],
    )
    atlas = EntityAtlas.build([_ctx("sales", cls)])
    assert "secret" not in json.dumps(atlas)
    assert _only(atlas)["occurrences"][0]["role"] == "copied"


def test_empty_and_malformed_rows():
    atlas = EntityAtlas.build([_ctx("a", {"uri": "http://x"}), {"name": "b", "ontology": None}])
    assert atlas["entities"] == []
    assert [c["entity_count"] for c in atlas["contexts"]] == [0, 0]
