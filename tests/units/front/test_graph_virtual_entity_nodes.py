"""The graph must show relationships whose target is a virtual (reference) entity.

A virtual entity has no triples in this context's graph (it is mapped in its
source context), so its IRI never appears as a subject. The D3 graph builder
skips relationship targets that are not subjects ("ghost entities"); virtual
entity IRIs must be exempt, otherwise those relationships silently vanish.
"""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

JS = Path(__file__).resolve().parents[3] / "src/front/static/query/js"
QUERY = (JS / "query.js").read_text(encoding="utf-8")
LOADERS = (JS / "query-loaders.js").read_text(encoding="utf-8")
D3 = (JS / "query-d3graph.js").read_text(encoding="utf-8")


def test_virtual_prefix_registry_is_declared_and_reset():
    assert "let virtualEntityPrefixes = [];" in QUERY
    assert "virtualEntityPrefixes = [];" in LOADERS


def test_loader_registers_instance_prefix_of_reference_classes():
    assert "cls.reference" in LOADERS
    assert "importedFrom" in LOADERS
    assert "virtualEntityPrefixes.push(" in LOADERS
    assert "instance_base" in LOADERS and "segment" in LOADERS


def test_graph_exempts_virtual_entity_iris_from_the_ghost_rule():
    assert "function virtualEntityForIri(" in D3
    assert "const virtualTarget = isObjectUri ? virtualEntityForIri(object) : null;" in D3
    assert "(objectHasTriples || virtualTarget)" in D3


def test_virtual_node_carries_its_class_and_flag():
    assert "virtual: !!virtualTarget" in D3
    assert "type: virtualTarget ? virtualTarget.name : null" in D3
    assert "typeUri: virtualTarget ? virtualTarget.uri : undefined" in D3
    # the same-id attribute bridge must not decorate a virtual stub
    assert "entity.virtual || entity.hasRealLabel" in D3
