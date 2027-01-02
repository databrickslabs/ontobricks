"""Studio edits of a relationship that links several pairs (#286)."""

import copy

import pytest

from back.core.errors import ValidationError
from back.objects.ontology import Ontology
from back.objects.ontology.autofix_apply import _op_clear_range, _op_merge_into, _op_rename, _op_set_domain
from back.objects.ontology.ClassModel import ClassModel
from back.objects.ontology.DesignChecks import DesignChecks
from back.objects.ontology.JsonViews import get_ontology_properties

pytestmark = pytest.mark.unit

BASE = "http://test.org/ontology#"
CREATOR = "http://purl.org/dc/terms/creator"
DOC = {"domain": "Document", "range": "Person"}
DATA = {"domain": "Dataset", "range": "Agent"}


def _classes(*names):
    return [{"name": n, "label": n, "uri": BASE + n, "dataProperties": []}
            for n in names or ("Document", "Person", "Dataset", "Agent")]


def _creator(*pairs, **extra):
    pairs = pairs or (DOC, DATA)
    prop = {"name": "creator", "label": "Creator", "uri": CREATOR, "type": "ObjectProperty",
            **pairs[0], **extra}
    return {**prop, "usages": [dict(p) for p in pairs]} if len(pairs) > 1 else prop


def _mapping(source, target, prop=CREATOR):
    return {"property": prop, "source_class": BASE + source, "target_class": BASE + target,
            "sql_query": "SELECT 1"}


@pytest.fixture
def session(domain_session):
    domain_session.ontology.update(copy.deepcopy(
        {"name": "t", "base_uri": BASE, "classes": _classes(), "properties": [_creator()]}))
    domain_session._data["assignment"]["relationships"] = [
        _mapping("Document", "Person"), _mapping("Dataset", "Agent")]
    return domain_session


def _save(session, prop, classes=None):
    Ontology(session).save_ontology_config_from_editor({"config": {
        "name": "t", "base_uri": BASE, "classes": classes or _classes(), "properties": [prop]}})
    return session.ontology["properties"][0]


def _mapped(session):
    return [m["source_class"].removeprefix(BASE) for m in session.get_relationship_mappings()]


def test_save_keeps_pairs_and_their_mappings(session):
    assert _save(session, _creator())["usages"] == [DOC, DATA]
    assert _mapped(session) == ["Document", "Dataset"]


def test_save_fixes_the_case_of_every_pair(session):
    saved = _save(session, _creator(DOC, {"domain": "dataset", "range": "AGENT"}))
    assert saved["usages"] == [DOC, DATA]


def test_removing_a_pair_drops_only_its_mapping(session):
    saved = _save(session, _creator(DATA))
    assert "usages" not in saved
    assert _mapped(session) == ["Dataset"]


def test_single_pair_mapping_is_left_alone_when_its_classes_look_stale(session):
    session.ontology["properties"] = [_creator(DOC)]
    session._data["assignment"]["relationships"] = [_mapping("Old", "Person")]
    _save(session, _creator(DOC))
    assert _mapped(session) == ["Old"]


def test_renaming_a_class_moves_the_mapping_of_its_pair(session):
    classes = _classes()
    classes[2].update(name="DataSet2")
    saved = _save(session, _creator(DOC, {"domain": "DataSet2", "range": "Agent"}), classes)
    assert saved["usages"][1]["domain"] == "DataSet2"
    assert _mapped(session) == ["Document", "DataSet2"]


def test_deleting_a_class_removes_its_pairs_only(session):
    Ontology(session).delete_class_by_uri(BASE + "Document")
    (prop,) = session.ontology["properties"]
    assert (prop["domain"], prop["range"]) == ("Dataset", "Agent")
    assert "usages" not in prop
    assert _mapped(session) == ["Dataset"]


def test_add_property_with_a_reused_iri_adds_a_pair(session):
    Ontology(session).add_property({"uri": CREATOR, "name": "creator", "type": "ObjectProperty",
                                    "domain": "Document", "range": "Agent"})
    (prop,) = session.ontology["properties"]
    assert len(prop["usages"]) == 3
    with pytest.raises(ValidationError):
        Ontology(session).add_property({"uri": CREATOR, "name": "creator",
                                        "type": "ObjectProperty", **DOC})


def test_add_property_still_refuses_a_duplicate_local_iri(session):
    session.ontology["properties"].append(
        {"uri": BASE + "knows", "name": "knows", "type": "ObjectProperty", **DOC})
    with pytest.raises(ValidationError):
        Ontology(session).add_property(
            {"uri": BASE + "knows", "name": "knows", "type": "ObjectProperty", **DATA})


def test_update_property_keeps_pairs_and_provenance(session):
    session.ontology["properties"][0]["importedFrom"] = {"uri": CREATOR}
    Ontology(session).update_property({"uri": CREATOR, "name": "creator", "label": "Author"})
    (prop,) = session.ontology["properties"]
    assert (prop["label"], prop["uri"]) == ("Author", CREATOR)
    assert prop["usages"] == [DOC, DATA]
    assert prop["importedFrom"] == {"uri": CREATOR}


def test_outgoing_relations_list_the_pair_of_the_class():
    config = {"classes": _classes(), "properties": [_creator()]}
    (row,) = ClassModel.outgoing_relations_for_class(config, "Dataset")
    assert row["range"] == "Agent"


def test_design_checks_cover_every_pair():
    config = {"classes": _classes("Document", "Person", "Agent"), "properties": [_creator()]}
    findings = DesignChecks.run(**config)["findings"]
    assert [f["domain"] for f in findings if f["rule"] == "DC-E02"] == ["Dataset"]
    config["classes"] = _classes()
    assert not [f for f in DesignChecks.run(**config)["findings"]
                if f["rule"] in ("DC-E02", "DC-E03", "DC-W01")]


def test_autofix_rename_and_merge_follow_every_pair():
    for op, params in ((_op_rename, {"new_name": "Corpus"}), (_op_merge_into, {"survivor": "Document"})):
        classes, props = _classes(), [_creator()]
        op({"target": {"kind": "class", "name": "Dataset"}, "params": params}, classes, props, [])
        assert props[0]["usages"][1]["domain"] == next(iter(params.values()))


def test_agent_and_json_views_list_every_pair(session):
    rows = get_ontology_properties({"ontology": session.ontology})
    assert [(r["domain"], r["range"]) for r in rows] == [
        ("Document", "Person"), ("Dataset", "Agent")]


def test_autofix_endpoint_edits_target_the_broken_pair():
    classes, target = _classes("Document", "Person", "Agent"), {"target": {"name": "creator"}}
    prop = _creator()
    _op_set_domain({**target, "params": {"domain": "Person"}}, classes, [prop], [])
    assert prop["usages"] == [DOC, {"domain": "Person", "range": "Agent"}]
    prop = _creator({"domain": "Document", "range": "Ghost"}, DATA)
    _op_clear_range(target, classes, [prop], [])
    assert (prop["domain"], prop["range"]) == ("Dataset", "Agent")
    assert "usages" not in prop


def test_single_pair_mapping_moves_to_the_first_pair_when_a_second_is_added(session):
    session.ontology["properties"] = [_creator(DOC)]
    session._data["assignment"]["relationships"] = [_mapping("Old", "Person")]
    _save(session, _creator())
    assert _mapped(session) == ["Document"]


def test_entity_import_keeps_every_selected_pair():
    from back.objects.ontology.EntityImport import EntityImport

    source = {"base_uri": "http://src.org/o#", "classes": _classes(), "properties": [_creator()]}
    target = []
    names, skipped = EntityImport._import_relationships(
        source, BASE, lambda name: (name, True), target,
        {"Document", "Person", "Dataset", "Agent"})
    assert (names, skipped) == (["creator"], [])
    assert target[0]["usages"] == [DOC, DATA]
    assert "reused" not in target[0]
