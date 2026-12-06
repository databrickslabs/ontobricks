"""Contract for the KG Explorer: ontology groups start expanded."""

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[3]
SIGMA_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"


def _load_groups(js: str) -> str:
    start = js.index("function _loadGroups(")
    return js[start : js.index("\n    }", start)]


def test_groups_are_not_collapsed_on_first_load() -> None:
    body = _load_groups(SIGMA_JS.read_text(encoding="utf-8"))
    assert "_groupsLoaded = true;" in body
    assert "_collapsedGroups.add" not in body


def test_collapse_all_stays_available() -> None:
    js = SIGMA_JS.read_text(encoding="utf-8")
    assert "collapseAllGroups: function ()" in js
    assert "expandAllGroups: function ()" in js
