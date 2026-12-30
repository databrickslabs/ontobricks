"""Contracts for the KG Explorer Details tab: sections start collapsed, except Attributes."""

import re
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[3]
SIGMA_JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"


def _sec_helper(js: str) -> str:
    start = js.index("function _sec(")
    return js[start : js.index("\n        }", start)]


def _sec_calls(js: str) -> list[str]:
    return re.findall(r"_sec\((?:[^;]|\n)*?\);", js[js.index("function _sec(") :])


def test_section_helper_collapses_unless_expanded() -> None:
    helper = _sec_helper(SIGMA_JS.read_text(encoding="utf-8"))
    assert "function _sec(icon, title, body, expanded)" in helper
    assert "' collapsed'" in helper
    assert "startOpen" not in helper


def test_only_attributes_section_starts_expanded() -> None:
    js = SIGMA_JS.read_text(encoding="utf-8")
    calls = _sec_calls(js)
    assert len(calls) >= 10
    open_calls = [c for c in calls if re.search(r",\s*true\);$", c)]
    assert len(open_calls) == 1
    assert "'Attributes'" in open_calls[0]
    assert not [c for c in calls if re.search(r",\s*false\);$", c)]


def test_entity_info_shows_domain_row() -> None:
    js = SIGMA_JS.read_text(encoding="utf-8")
    info_start = js.index("var infoBody = ")
    info_block = js[info_start : js.index("html += _sec('bi bi-card-list'", info_start)]
    assert "> Context</span>" in info_block
    assert "entity.virtual && classInfo && classInfo.sourceDomain" in info_block
    assert "currentDomainName" in info_block


def test_class_info_exposes_source_domain_of_reference_classes() -> None:
    loaders = (REPO_ROOT / "src/front/static/query/js/query-loaders.js").read_text(encoding="utf-8")
    assert "sourceDomain: (cls.reference && cls.importedFrom && cls.importedFrom.domain)" in loaders
