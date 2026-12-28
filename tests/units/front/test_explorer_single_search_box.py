"""The Explorer Search tab is one search box with optional advanced filters (issue #334).

The filter functions run under node against stub controls.
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
HTML = REPO_ROOT / "src/front/templates/partials/dtwin/_query_sigmagraph.html"
JS = REPO_ROOT / "src/front/static/query/js/query-sigmagraph.js"

STUDY = "http://ex.org/onto#Study"

_STUBS = """
const classes = () => { const s = new Set(['d-none']); return {
  add: c => s.add(c), remove: c => s.delete(c), contains: c => s.has(c),
  toggle: (c, on) => on ? s.add(c) : s.delete(c) }; };
const select = (options, value) => ({ options, value,
  get selectedOptions() { return this.options.filter(o => o.value === this.value); } });
const els = {
  sgFilterEntityType: select([{ value: '', textContent: 'All' },
    { value: '%s', textContent: '📦 Study' }], ''),
  sgFilterMatchType: select([['contains', 'Contains'], ['exact', 'Exact']]
    .map(([value, textContent]) => ({ value, textContent })), 'contains'),
  sgFilterValue: { value: '' },
  sgActiveFilters: { classList: classes() },
  sgActiveFiltersText: { textContent: '' },
};
const document = { getElementById: id => els[id] || null };
const _showPlaceholder = () => {}, _showEmptyState = () => {};
let _renderer = null, _graph = null, _graphFilterActive = true, sent = null;
const performance = { now: () => 0 }, _searchTiming = {};
const _resetSearchTiming = () => {}, _searchTimerStart = () => {}, _showGraphLoading = () => {};
const _clearPathHighlight = () => {}, _hideGraphLoading = () => {}, _withGraphSource = x => x;
const _fetchWithTimeout = async (url, options) => { sent = JSON.parse(options.body); };
const _parseJsonResponse = async () => ({ success: false });
const state = () => ({
  shown: !els.sgActiveFilters.classList.contains('d-none'),
  text: els.sgActiveFiltersText.textContent,
  type: els.sgFilterEntityType.value, match: els.sgFilterMatchType.value,
  value: els.sgFilterValue.value, sent });
""" % STUDY


@pytest.fixture(scope="module")
def html() -> str:
    return HTML.read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def source() -> str:
    return JS.read_text(encoding="utf-8")


def _function(source: str, name: str) -> str:
    match = re.search(rf"^    (?:async )?function {name}\(.*?^    \}}\n", source, re.S | re.M)
    assert match, name
    return match.group(0)


@pytest.fixture
def run(source):
    if not shutil.which("node"):
        pytest.skip("node is not installed")
    names = (
        "_updateActiveFilters",
        "_resetSearchFilters",
        "_clearGraphFilter",
        "_executeGraphSearch",
    )
    code = _STUBS + "\n".join(_function(source, name) for name in names)

    def _run(steps: str) -> dict:
        script = f"{code}\n(async () => {{ {steps}\nconsole.log(JSON.stringify(state())); }})();"
        done = subprocess.run(
            ["node", "-"],
            input=script,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=60,
        )
        assert done.returncode == 0, done.stderr
        return json.loads(done.stdout)

    return _run


def _search_pane(html: str) -> str:
    return html[html.index('id="sgTabFilterPane"') : html.index('id="sgSeedPreviewModal"')]


class TestLayout:
    def test_search_box_comes_first_and_is_labelled(self, html):
        pane = _search_pane(html)
        assert pane.index('id="sgFilterValue"') < pane.index('id="sgAdvancedFilters"')
        assert 'for="sgFilterValue"' in pane

    def test_entity_and_match_are_in_the_closed_advanced_section(self, html):
        section = re.search(r"<details[^>]*id=\"sgAdvancedFilters\"[^>]*>.*?</details>", html, re.S)
        assert section
        assert not re.search(r"<details[^>]*\sopen\b", section.group(0))
        assert 'id="sgFilterEntityType"' in section.group(0)
        assert 'id="sgFilterMatchType"' in section.group(0)
        assert section.group(0).count('data-sg-change="updateActiveFilters"') == 2

    def test_active_filters_are_outside_the_section(self, html):
        pane = _search_pane(html)
        assert pane.index("</details>") < pane.index('id="sgActiveFilters"')
        assert 'data-sg-action="resetSearchFilters"' in pane


class TestActiveFilters:
    def test_nothing_is_shown_with_the_defaults(self, run):
        assert run("_updateActiveFilters();")["shown"] is False

    @pytest.mark.parametrize(
        ("steps", "text"),
        [
            (f"els.sgFilterEntityType.value = '{STUDY}';", "📦 Study"),
            ("els.sgFilterMatchType.value = 'exact';", "Exact"),
            (
                f"els.sgFilterEntityType.value = '{STUDY}'; els.sgFilterMatchType.value = 'exact';",
                "📦 Study · Exact",
            ),
        ],
    )
    def test_changed_filters_are_shown(self, run, steps, text):
        state = run(steps + "_updateActiveFilters();")
        assert (state["shown"], state["text"]) == (True, text)

    def test_reset_keeps_the_search_text(self, run):
        state = run(
            f"els.sgFilterValue.value = 'abc'; els.sgFilterEntityType.value = '{STUDY}';"
            "els.sgFilterMatchType.value = 'exact'; _updateActiveFilters(); _resetSearchFilters();"
        )
        assert state == {
            "shown": False,
            "text": "",
            "type": "",
            "match": "contains",
            "value": "abc",
            "sent": None,
        }

    def test_clear_resets_the_filters_too(self, run):
        state = run(
            "els.sgFilterValue.value = 'abc'; els.sgFilterMatchType.value = 'exact';"
            "_updateActiveFilters(); _clearGraphFilter();"
        )
        assert (state["value"], state["match"], state["shown"]) == ("", "contains", False)


class TestSearchRequest:
    def test_text_alone_searches_everything(self, run):
        state = run("els.sgFilterValue.value = ' client '; await _executeGraphSearch();")
        assert state["sent"] == {
            "phase": "preview",
            "entity_type": "",
            "field": "any",
            "match_type": "contains",
            "value": "client",
        }

    def test_filters_set_by_another_page_are_sent_and_shown(self, run):
        state = run(
            "els.sgFilterValue.value = 'x'; els.sgFilterMatchType.value = 'exact';"
            "await _executeGraphSearch();"
        )
        assert state["sent"]["match_type"] == "exact"
        assert (state["shown"], state["text"]) == (True, "Exact")


def test_jumping_to_an_entity_leaves_the_match_filter_alone(source):
    """An exact match left behind would silently restrict the user's next search."""
    focus = source.split("focusEntityByUri:", 1)[1].split("\n        },\n", 1)[0]
    assert "match_type: matchType" in focus
    assert "sgFilterMatchType" not in focus
