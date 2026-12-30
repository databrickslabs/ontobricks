"""Business rules → Inferred tab uses the shared work-list template.

Filter bar (search + Status/Provenance dropdowns + count) above a compact
``ob-runs-table`` with sortable headers; filtering and sorting act on the
data so they span every page.
"""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
TPL = (ROOT / "src/front/templates/partials/dtwin/_query_reasoning.html").read_text(
    encoding="utf-8"
)
JS = (ROOT / "src/front/static/query/js/query-reasoning.js").read_text(encoding="utf-8")
COMPONENTS_CSS = (ROOT / "src/front/static/global/css/components.css").read_text(
    encoding="utf-8"
)


def _pane() -> str:
    start = TPL.index('id="pane-inferred"')
    return TPL[start : TPL.index("</table>", start)]


def test_pane_uses_the_shared_work_list_chrome():
    pane = _pane()
    assert 'class="ob-filter-bar"' in pane
    assert 'class="ob-filter-search"' in pane
    assert "ob-filter-btn" in pane
    assert 'class="ob-runs-count' in pane
    assert "table table-hover align-middle ob-runs-table" in pane
    assert "table-striped" not in pane
    assert "table-light" not in pane
    assert "style=" not in pane


@pytest.mark.parametrize(
    "element_id",
    [
        "inferredTriplesSearch",
        "inferredTriplesStatusFilter",
        "inferredTriplesProvenanceFilter",
        "inferredTriplesCount",
        "inferredTriplesNoMatch",
    ],
)
def test_hooks_exist_in_markup_and_script(element_id):
    assert f'id="{element_id}"' in TPL
    assert element_id in JS


@pytest.mark.parametrize("key", ["subject", "predicate", "object", "provenance", "status"])
def test_every_column_is_sortable(key):
    assert f'data-sort-key="{key}"' in _pane()


def test_headers_expose_aria_sort():
    assert _pane().count('aria-sort="none"') == 5
    assert "'aria-sort'" in JS or '"aria-sort"' in JS or "setAttribute('aria-sort'" in JS


def test_filters_and_sort_run_on_data_before_pagination():
    assert "_applyInferredList()" in JS
    assert "_matchesInferredFilters" in JS
    assert "_sortInferredBy" in JS
    assert "this._inferredView" in JS
    assert "_initInferredList()" in JS


def test_sort_button_style_is_shared():
    assert ".ob-sort-btn" in COMPONENTS_CSS
