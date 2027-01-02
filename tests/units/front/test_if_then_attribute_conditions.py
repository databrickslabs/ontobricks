"""Contract: IF-THEN attribute conditions offer every selected IF entity.

Selecting N entities as IF must propose the same N entities as condition
subjects. Attribute resolution walks the parent chain (inherited attributes
count) and the editor re-seeds its class/property source from the graph config
so a stale ``init()`` snapshot cannot hide an entity.
"""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
IF_THEN_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-if-then.js"


def _source() -> str:
    return IF_THEN_JS.read_text(encoding="utf-8")


def _method_body(name: str) -> str:
    """Return the body of the ``[async ]name(...) { ... }`` object method."""
    source = _source()
    match = re.search(rf"\n    (?:async\s+)?{re.escape(name)}\(", source)
    assert match, f"method {name} not found in ontology-if-then.js"
    start = match.start()
    i = source.index("{", start) + 1
    depth = 1
    body_start = i
    while i < len(source) and depth > 0:
        if source[i] == "{":
            depth += 1
        elif source[i] == "}":
            depth -= 1
        i += 1
    assert depth == 0, f"unbalanced braces in {name}"
    return source[body_start : i - 1]


def test_condition_subjects_are_not_filtered_by_attributes():
    body = _method_body("_renderConditions")
    assert "const entIds = this._attributeSubjects();" in body, (
        "every non-virtual IF entity must be offered as a condition subject"
    )
    assert "_dataPropsForClass(id).length" not in body, (
        "_renderConditions must not filter IF entities on attribute presence"
    )


def test_virtual_entities_can_be_attribute_condition_subjects():
    # Rules read a virtual entity's attributes: conditions accept every IF entity.
    subjects = _method_body("_attributeSubjects")
    assert "[...this.ifNodes]" in subjects, (
        "attribute condition subjects include virtual entities (read-only)"
    )
    is_virtual = _method_body("_isVirtualClass")
    assert "c.reference" in is_virtual, (
        "a virtual entity is a class flagged reference"
    )


def test_virtual_entities_are_never_set_attribute_subjects():
    # A set-attribute action writes: a virtual entity can never be its subject.
    subjects = _method_body("_assignmentSubjects")
    assert "_isVirtualClass(id)" in subjects, (
        "set-attribute subjects must exclude virtual entities"
    )


def test_set_attribute_actions_use_local_subjects_only():
    body = _method_body("_renderAssignments")
    assert "const entIds = this._assignmentSubjects();" in body, (
        "set-attribute actions must use the local-only subjects"
    )
    assert "const ifIds = this._assignmentSubjects();" in _method_body("addAssignmentRow")


def test_new_condition_row_falls_back_to_any_if_entity():
    body = _method_body("addConditionRow")
    assert "ifIds[0]" in body, (
        "subject default must fall back to any IF entity, not stay empty"
    )


def test_attribute_lookup_walks_parent_chain():
    chain = _method_body("_classChain")
    assert "cls.parent" in chain or "cls ? cls.parent" in chain, (
        "_classChain must follow the parent link"
    )
    assert "seen" in chain, "_classChain must guard against inheritance cycles"

    props = _method_body("_dataPropsForClass")
    assert "_classChain(nodeId)" in props, (
        "_dataPropsForClass must include inherited attributes via _classChain"
    )


def test_editor_reseeds_raw_classes_with_virtual_attributes():
    body = _method_body("_openEditor")
    assert "await this._fetchRuleOntology()" in body, (
        "editor must read the ontology with the virtual entities' attributes"
    )
    assert "this._rawClasses = source.classes" in body, (
        "editor must re-seed _rawClasses from that ontology"
    )
    assert "this._rawProperties = source.properties" in body, (
        "editor must re-seed _rawProperties from that ontology"
    )
    assert "get-loaded-ontology?rules=true" in _method_body("_fetchRuleOntology"), (
        "the rules view asks for the virtual attributes explicitly"
    )


def test_enum_and_codelist_values_are_resolved_for_conditions_and_assignments():
    body = _method_body("_allowedValuesForAttr")
    assert "_classChain(nodeId)" in body, (
        "allowed values lookup must walk the inheritance chain"
    )
    assert "attrDef.codeListUri" in body and "attrDef.enumValues" in body, (
        "allowed values lookup must support both code lists and inline enumValues"
    )

    cond_body = _method_body("_renderConditions")
    assert "_allowedValuesForAttr(c.subjectNodeId, c.property)" in cond_body
    assert "_renderValueControl(allowed, c.value" in cond_body

    assign_body = _method_body("_renderAssignments")
    assert "_allowedValuesForAttr(a.subjectNodeId, a.property)" in assign_body
    assert "_renderValueControl(allowed, a.value" in assign_body


def test_enum_condition_defaults_operator_to_equal():
    body = _method_body("_onConditionChange")
    assert "_allowedValuesForAttr(c.subjectNodeId, value)" in body
    assert "c.op = 'equal'" in body
