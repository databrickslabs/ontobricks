"""The Manual mapping tree must show labels, not opaque IRI local names.

Issue #142: ontologies like CCO and BFO use local names such as ``ont00000003``.
These tests build the tree under node and check the rows it renders. The IRI
stays the mapping key, so ``data-uri`` and ``data-name`` must not change.
"""

import json
import re
import shutil
import subprocess
from html import unescape
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
PAIRS_JS = REPO_ROOT / "src/front/static/global/js/property-pairs.js"
STATIC = REPO_ROOT / "src/front/static"
SCRIPTS = [
    STATIC / "global/js/utils.js",
    STATIC / "global/js/mapping-core.js",
    STATIC / "mapping/js/mapping-manual.js",
]

pytestmark = pytest.mark.skipif(
    shutil.which("node") is None, reason="node is required to run the frontend module"
)

NS = "https://www.commoncoreontologies.org/"

_PRELUDE = """
const fs = require('fs');
const vm = require('vm');
global.window = global;
global.addEventListener = () => {};
const tree = { innerHTML: '', querySelector: () => null, querySelectorAll: () => [] };
global.document = {
    readyState: 'complete',
    documentElement: { dataset: {} },
    getElementById: id => (id === 'manualAssignmentTree' ? tree : null),
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: () => {},
};
console.log = () => {};
const load = p => vm.runInThisContext(fs.readFileSync(p, 'utf8'), { filename: p });
"""


def _rows(classes, properties=()):
    """Build the tree and return its item rows, in display order."""
    ontology = {"classes": classes, "properties": list(properties)}
    script = "\n".join(
        [
            _PRELUDE,
            *(f"load({json.dumps(str(path))});" for path in (PAIRS_JS, *SCRIPTS)),
            f"MappingState.loadedOntology = {json.dumps(ontology)};",
            "MappingState.config = { entities: [], relationships: [] };",
            "window.ManualModule.buildTree();",
            "process.stdout.write(JSON.stringify(tree.innerHTML));",
        ]
    )
    done = subprocess.run(
        ["node", "-e", script],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    rows = []
    for chunk in json.loads(done.stdout).split('<li class="manual-tree-node item-node')[
        1:
    ]:
        name = re.search(r'<span class="item-name"([^>]*)>(.*?)</span>', chunk, re.S)
        title = re.search(r'title="([^"]*)"', name[1])
        rows.append(
            {
                "html": name[2],
                "text": unescape(re.sub(r"<[^>]+>", "", name[2])),
                "muted": [
                    unescape(m)
                    for m in re.findall(
                        r'<small class="text-muted">(.*?)</small>', name[2]
                    )
                ],
                "title": unescape(title[1]) if title else None,
                "uri": unescape(re.search(r'data-uri="([^"]*)"', chunk)[1]),
                "name": unescape(re.search(r'data-name="([^"]*)"', chunk)[1]),
                "label": unescape(re.search(r'data-label="([^"]*)"', chunk)[1]),
            }
        )
    return rows


def _cls(name, label=None, **extra):
    return {
        "uri": NS + name,
        "name": name,
        **({"label": label} if label else {}),
        **extra,
    }


def _prop(name, domain, range_, label=None, **extra):
    return {
        **_cls(name, label),
        "type": "ObjectProperty",
        "domain": domain,
        "range": range_,
        **extra,
    }


def test_entity_with_a_label_shows_label_then_muted_local_name():
    (row,) = _rows([_cls("ont00000003", "Agent")])
    assert row["text"] == "Agent ont00000003"
    assert row["muted"] == ["ont00000003"]
    assert row["title"] == NS + "ont00000003"


@pytest.mark.parametrize("label", [None, "Customer"])
def test_entity_without_a_distinct_label_shows_the_name_once(label):
    (row,) = _rows([_cls("Customer", label)])
    assert row["text"] == "Customer"
    assert row["muted"] == []
    assert row["title"] == NS + "Customer"


CLASSES = [_cls("ont00000003", "Agent"), _cls("ont00000005", "Act")]


@pytest.mark.parametrize(
    "domain, range_",
    [("ont00000003", "ont00000005"), (NS + "ont00000003", NS + "ont00000005")],
    ids=["local-names", "full-iris"],
)
def test_relationship_with_labels_uses_them_for_property_and_endpoints(domain, range_):
    row = _rows(CLASSES, [_prop("ont00001833", domain, range_, "agent in")])[-1]
    assert row["text"] == "agent in ont00001833 (Agent → Act)"
    assert row["muted"] == ["ont00001833", "(Agent → Act)"]
    assert row["title"] == NS + "ont00001833"


def test_reversed_relationship_swaps_the_endpoint_labels():
    prop = _prop(
        "ont00001833", "ont00000003", "ont00000005", "agent in", direction="reverse"
    )
    assert _rows(CLASSES, [prop])[-1]["text"] == "agent in ont00001833 (Act → Agent)"


def test_relationship_without_labels_shows_names_once():
    # "Order" is not a listed class, so its IRI fragment is all there is to show.
    row = _rows([_cls("Customer")], [_prop("places", "Customer", NS + "Order")])[-1]
    assert row["text"] == "places (Customer → Order)"
    assert row["muted"] == ["(Customer → Order)"]


def test_mapping_keys_do_not_change():
    entity, relationship = _rows(
        [_cls("ont00000003", "Agent")],
        [_prop("ont00001833", "ont00000003", "ont00000003", "agent in")],
    )
    assert (entity["uri"], entity["name"]) == (NS + "ont00000003", "ont00000003")
    assert (relationship["uri"], relationship["name"]) == (
        NS + "ont00001833",
        "ont00001833",
    )
    assert (entity["label"], relationship["label"]) == ("Agent", "agent in")


def test_rows_are_sorted_by_the_text_shown():
    rows = _rows([_cls("ont1", "Vehicle"), _cls("ont2", "Agent"), _cls("Person")])
    assert [r["text"] for r in rows] == ["Agent ont2", "Person", "Vehicle ont1"]


def test_labels_are_escaped():
    label = '<img src=x onerror="alert(1)"> & Co'
    entity, relationship = _rows(
        [_cls("ont1", label)], [_prop("ont2", "ont1", "ont1", label)]
    )
    assert "<img" not in entity["html"] + relationship["html"]
    assert entity["text"] == f"{label} ont1"
    assert entity["label"] == label
    assert relationship["text"] == f"{label} ont2 ({label} → {label})"


def test_rdfs_terms_use_the_iri_for_the_local_name():
    # The RDFS importer stores the label in ``name``; endpoints keep IRI local names.
    agent = {"uri": NS + "ont1", "name": "Agent", "label": "Agent"}
    entity, relationship = _rows([agent], [_prop("knows", "ont1", "ont1")])
    assert entity["text"] == "Agent ont1"
    assert entity["name"] == "Agent"
    assert relationship["text"] == "knows (Agent → Agent)"


def test_muted_name_is_the_real_iri_local_name():
    # The OWL importer turns ``BFO_0000001`` into the name ``Bfo0000001``.
    uri = NS + "BFO_0000001"
    labelled, unlabelled = (
        _rows([{"uri": uri, "name": "Bfo0000001", "label": label}])[0]
        for label in ("entity", "Bfo0000001")
    )
    assert labelled["text"] == "entity BFO_0000001"
    assert unlabelled["text"] == "Bfo0000001"


def test_full_iri_endpoint_never_takes_a_label_from_another_namespace():
    prop = _prop("p", "https://b.example/ont00000005", NS + "ont00000003")
    assert _rows(CLASSES, [prop])[-1]["text"] == "p (ont00000005 → Agent)"


A, B = "https://a.example/", "https://b.example/"
PARTIES = [
    {"uri": A + "BFO_1", "name": "Bfo1", "label": "Person"},
    {"uri": B + "BFO_1", "name": "Bfo1", "label": "Organization"},
    _cls("Customer"),
]


def test_qualified_endpoints_tell_same_named_classes_apart():
    prop = _prop("p", "Bfo1", "Bfo1", domain_uri=B + "BFO_1", range_uri=A + "BFO_1")
    assert _rows(PARTIES, [prop])[-1]["text"] == "p (Organization → Person)"


def test_full_iri_endpoint_wins_over_a_stale_qualified_one():
    prop = _prop("p", B + "BFO_1", "Customer", domain_uri=A + "BFO_1")
    assert _rows(PARTIES, [prop])[-1]["text"] == "p (Organization → Customer)"


def test_stale_qualified_endpoint_is_ignored():
    # Editing a relationship updates ``domain`` but can leave ``domain_uri`` behind.
    prop = _prop("p", "Customer", "Bfo1", domain_uri=B + "BFO_1", range_uri=A + "BFO_1")
    assert _rows(PARTIES, [prop])[-1]["text"] == "p (Customer → Person)"
