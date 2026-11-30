"""Every list / grid in the app uses the shared Work-List template.

See ``.cursor/11-frontend-design.mdc`` → *Work-List Template*: one table style
(``table table-hover align-middle ob-runs-table``), sortable headers through
``data-ob-sortable`` and a filter bar above lists that can grow long. The
shared helper is ``global/js/list-filter.js`` (``ObListFilter``), loaded
from ``base.html``.
"""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
FRONT = ROOT / "src/front"
SOURCES = sorted([*FRONT.rglob("*.html"), *FRONT.rglob("*.js")])

# Bootstrap table variants that the work-list template replaces.
FORBIDDEN = re.compile(
    r"\btable-(?:sm|striped|bordered|borderless|light|dark)\b|\bob-table\b"
)
TABLE_OPEN = re.compile(r"<table\b[^>]*>", re.S)

# Matrix layout with its own cell grid (Registry → Teams permission matrix).
NOT_A_LIST = {"static/registry/js/registry-teams.js"}


def _rel(path: Path) -> str:
    return path.relative_to(FRONT).as_posix()


def _vendored(path: Path) -> bool:
    return ".min." in path.name or "/vendor/" in path.as_posix()


@pytest.mark.parametrize("path", [p for p in SOURCES if not _vendored(p)], ids=_rel)
def test_no_legacy_bootstrap_table_variants(path):
    text = path.read_text(encoding="utf-8")
    assert not FORBIDDEN.search(text), (
        f"{_rel(path)} uses a legacy table variant; use the Work-List template"
    )


@pytest.mark.parametrize("path", [p for p in SOURCES if not _vendored(p)], ids=_rel)
def test_every_table_uses_the_work_list_class(path):
    if _rel(path) in NOT_A_LIST:
        pytest.skip("matrix layout")
    text = path.read_text(encoding="utf-8")
    for tag in TABLE_OPEN.findall(text):
        assert "ob-runs-table" in tag, f"{_rel(path)}: {tag[:120]}"


def test_list_filter_is_loaded_on_every_page():
    base = (FRONT / "templates/base.html").read_text(encoding="utf-8")
    assert "global/js/list-filter.js" in base


def test_list_filter_helper_supports_sorting_and_declarative_filters():
    js = (FRONT / "static/global/js/list-filter.js").read_text(encoding="utf-8")
    assert "table[data-ob-sortable]" in js
    assert "data-ob-filter" in js
    assert "data-no-sort" in js
    assert "aria-sort" in js
    assert "MutationObserver" in js
    # Idempotent: extra <script> includes must not rebind the observer.
    assert "window.ObListFilter = window.ObListFilter ||" in js


def test_shared_css_ships_the_list_modifiers():
    css = (FRONT / "static/global/css/components.css").read_text(encoding="utf-8")
    for selector in (
        ".ob-sort-btn",
        ".ob-runs-table--wrap",
        ".ob-runs-table--sticky",
        ".ob-cell-truncate",
    ):
        assert selector in css


def test_rules_and_skill_document_the_default():
    rule = (ROOT / ".cursor/11-frontend-design.mdc").read_text(encoding="utf-8")
    assert "app-wide default for EVERY list" in rule
    assert "data-ob-sortable" in rule
    skill = (ROOT / ".claude/skills/frontend-design/SKILL.md").read_text(encoding="utf-8")
    assert "ObListFilter" in skill
    assert "data-ob-sortable" in skill
