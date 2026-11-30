"""Reasoning page: a removal-only run is reported and can be applied.

Regression: a run whose Complex rule only removes triples showed
"No new findings" and hid the Materialise panel, so the triples it selected
could never be hidden from this page.
"""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
JS = (ROOT / "src/front/static/query/js/query-reasoning.js").read_text(encoding="utf-8")
TPL = (ROOT / "src/front/templates/partials/dtwin/_query_reasoning.html").read_text(
    encoding="utf-8"
)


def _method(name: str) -> str:
    start = JS.index(f"    {name}(")
    return JS[start : JS.index("\n    },\n", start)]


def test_report_counts_the_triples_each_phase_hides():
    report = _method("_renderExecutionReport")
    assert "_removed_count`]" in report
    assert "to hide" in report
    assert "stats.total_removed" in report


def test_materialise_panel_is_shown_for_removals_too():
    panel = _method("_showMaterializePanel")
    assert "result.removed_triples" in panel
    assert "inferred.length > 0 || removed.length > 0" in panel
    # Removals only apply to the graph; the Delta export writes inferred triples.
    assert "materializeDeltaOption" in panel
    assert 'id="materializeDeltaOption"' in TPL
    assert 'id="materializeRemovalNote"' in TPL


def test_materialise_result_reports_hidden_triples():
    run = _method("async runMaterialize")
    assert "materialize_graph_removed_count" in run
    assert "triples hidden in graph" in run


def test_inferred_tab_lists_the_removed_triples_too():
    completed = _method("onTaskCompleted")
    assert "result.removed_triples" in completed
    assert "_removed: true" in completed
    row = _method("_renderInferredPage")
    assert "t._removed" in row
    assert "Removed" in row
    assert "text-decoration-line-through" in row


def test_inferred_tab_badges_count_additions_and_removals():
    badges = _method("_updateTabBadges")
    assert "tabBadgeRemoved" in badges
    assert 'id="tabBadgeRemoved"' in TPL
    assert "No inferred or removed triples." in TPL
