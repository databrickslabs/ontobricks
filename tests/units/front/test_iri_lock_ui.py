"""Studio shows that a reused IRI does not follow a rename (#286)."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

JS = (
    Path(__file__).resolve().parents[3]
    / "src/front/static/ontology/js/ontology-shared-panels.js"
).read_text(encoding="utf-8")

pytestmark = pytest.mark.unit


@pytest.mark.skipif(shutil.which("node") is None, reason="node is required")
def test_lock_rule_matches_the_backend():
    """Same cases as ClassModel.is_iri_locked in tests/units/ontology/test_uri_rename.py."""
    source = re.search(r"function isIriLocked[\s\S]*?\n}", JS).group(0)
    base = "http://test.org/ontology#"
    dct = "http://purl.org/dc/terms/creator"
    cases = [
        [{"uri": base + "Order"}, base],
        [{"uri": base + "Order"}, "http://test.org/ontology"],
        [{"uri": dct}, base],
        [{"uri": "http://test.org/ontology/vocab#Order"}, base],
        [{"uri": base + "Order", "importedFrom": {"uri": base + "Order"}}, base],
        [{"uri": dct, "importedFrom": {"uri": dct}}, ""],
        [{"uri": dct}, ""],
        [{"name": "New"}, base],
    ]
    code = f"{source}\nconsole.log(JSON.stringify({json.dumps(cases)}.map(c => isIriLocked(...c))))"
    out = subprocess.run(["node", "-e", code], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == [False, False, True, True, True, True, False, False]


def test_every_edit_header_passes_the_item_to_the_lock():
    header = JS.split("function setSharedPanelHeader")[1].split("\n}")[0]
    assert "bi-lock" in header and "isIriLocked(" in header
    assert JS.count("cls.uri || '',\n        cls\n") == 2
    assert JS.count("prop.uri || '',\n        prop\n") == 2
