"""Ontology → Evolve coverage table explains every reason it can show.

Each obligation carries a machine reason (``class_not_mapped``...). The UI turns
it into a short sentence plus a tooltip saying what it means and what to check,
so a builder is never left with a bare code. The reason codes are read from the
backend source so a new one cannot ship without text.
"""

import ast
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
EVOLVE_JS = REPO_ROOT / "src/front/static/ontology/js/ontology-evolve.js"
EVOLUTION_PKG = REPO_ROOT / "src/back/objects/ontology/evolution"
OBLIGATION_FILES = ("CoverageService.py", "CoverageLedger.py", "PathGapFinder.py")

pytestmark = pytest.mark.unit


def _emitted_reasons() -> set[str]:
    """String reasons passed to ``ledger.ob(key, kind, state, reason)``."""
    found: set[str] = set()
    for name in OBLIGATION_FILES:
        tree = ast.parse((EVOLUTION_PKG / name).read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if not (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "ob"
            ):
                continue
            reason = node.args[3] if len(node.args) > 3 else None
            for kw in node.keywords:
                if kw.arg == "reason":
                    reason = kw.value
            if reason is None:
                continue
            found.update(
                n.value
                for n in ast.walk(reason)
                if isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value
            )
    return found


def _js_keys(table: str) -> set[str]:
    source = EVOLVE_JS.read_text(encoding="utf-8")
    body = source[source.index(f"    {table}: {{") :]
    body = body[: body.index("\n    },")]
    return set(re.findall(r"^        ([A-Za-z_0-9]+):", body, flags=re.M))


def test_the_reason_scan_finds_the_known_codes():
    assert {"class_not_mapped", "no_output_class", "attribute_not_mapped"} <= (
        _emitted_reasons()
    )


def test_every_emitted_reason_has_a_sentence_and_a_tooltip():
    emitted = _emitted_reasons()
    # Reasons that only say a check passed need no "what to check" help.
    informational = {"mapping_checked", "value_checked"}
    assert emitted - _js_keys("REASONS") == set()
    assert emitted - informational - _js_keys("REASON_HELP") == set()


def test_every_state_and_kind_has_a_tooltip():
    states = set(
        re.findall(
            r'^    ([A-Z_]+) = "',
            (EVOLUTION_PKG / "CoverageState.py").read_text(),
            re.M,
        )
    )
    assert states and states <= _js_keys("STATE_HELP")
    kinds = {
        "entity",
        "class",
        "mapping",
        "relationship",
        "filter",
        "property",
        "source",
        "metric",
    }
    assert kinds <= _js_keys("KIND_HELP")


@pytest.mark.skipif(shutil.which("node") is None, reason="node is required")
def test_why_cell_shows_the_sentence_and_a_tooltip_with_the_code():
    script = f"""
        const fs = require('fs');
        global.window = {{}};
        global.document = {{ getElementById: () => ({{}}) }};
        global.escapeHtml = (s) => String(s).replace(/"/g, '&quot;');
        eval(fs.readFileSync({json.dumps(str(EVOLVE_JS))}, 'utf8'));
        const m = window.EvolveModule;
        console.log(JSON.stringify({{
            known: m._whyHtml('class_not_mapped'),
            unknown: m._whyHtml('brand_new_code'),
            none: m._whyHtml(''),
        }}));
    """
    done = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, timeout=30
    )
    assert done.returncode == 0, done.stderr
    out = json.loads(done.stdout)
    assert "no usable data mapping" in out["known"]
    assert 'title="' in out["known"] and "Code: class_not_mapped" in out["known"]
    assert "custom SQL query" in out["known"]
    # An unmapped code still shows (and exposes) the raw value.
    assert "brand_new_code" in out["unknown"]
    assert out["none"] == ""
