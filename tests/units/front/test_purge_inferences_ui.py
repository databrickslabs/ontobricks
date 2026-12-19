"""UI contracts for the shared materialized-inference purge action."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (REPO_ROOT / relative).read_text(encoding="utf-8")


def test_shared_purge_button_is_omitted_from_cohorts_and_reasoning():
    include = '{% include "partials/dtwin/_purge_inferences_button.html" %}'
    assert include not in _read("src/front/templates/partials/ontology/_ontology_cohorts.html")
    assert include not in _read("src/front/templates/partials/dtwin/_query_cohorts.html")
    assert include not in _read("src/front/templates/partials/dtwin/_query_reasoning.html")


def test_build_purge_lives_in_header_kebab_not_inferred_tab():
    build = _read("src/front/templates/partials/dtwin/_query_build.html")
    more = _read("src/front/templates/partials/dtwin/_build_more_actions.html")
    header = build.split('id="buildHeaderActions"', 1)[1].split('id="buildPageTabs"', 1)[0]
    inferred = build.split('id="buildPaneInferred"', 1)[1].split('id="buildPaneCache"', 1)[0]
    assert '_build_more_actions.html' in header
    assert 'js-purge-inferences-btn' in more
    assert '_purge_inferences_button.html' not in inferred
    assert 'js-purge-inferences-btn' not in inferred


def test_build_more_actions_offers_purge_only():
    more = _read("src/front/templates/partials/dtwin/_build_more_actions.html")
    assert 'bi-three-dots-vertical' in more
    assert 'ob-dbx-menu-toggle' in more
    assert 'ob-dbx-menu' in more
    assert 'border-0' in more
    assert 'btn-outline-secondary' not in more
    assert 'text-danger' not in more
    assert 'ob-dbx-menu-label">Purge overrides' in more
    assert 'Refresh cache' not in more
    assert 'js-dbx-adjacency-refresh' not in more


def test_ob_dbx_menu_lives_in_shared_components_css():
    css = _read("src/front/static/global/css/components.css")
    assert '.ob-dbx-menu' in css
    assert '.ob-dbx-menu-icon' in css
    assert '.ob-dbx-menu-label' in css
    assert '.ob-dbx-menu-toggle' in css
    assert 'font-size: 0.8125rem' in css
    # Must not be re-declared in the Build-only stylesheet.
    sync_css = _read("src/front/static/query/css/query-sync.css")
    assert '.ob-dbx-menu' not in sync_css


def test_purge_label_is_plain_purge_and_refreshes_inferred_breakdown():
    js = _read("src/front/static/query/js/query-purge-inferences.js")
    assert "InferredBreakdownModule.load()" in js


def test_shared_button_uses_destructive_style_without_inline_handler():
    html = _read(
        "src/front/templates/partials/dtwin/_purge_inferences_button.html"
    )
    assert "</i>Purge" in html
    assert "Purge Inferences" not in html
    assert "btn-outline-danger" in html
    assert "js-purge-inferences-btn" in html
    assert "onclick=" not in html


def test_shared_action_confirms_checks_permission_and_calls_endpoint():
    js = _read("src/front/static/query/js/query-purge-inferences.js")
    assert "showConfirmDialog" in js
    assert "canRefreshGraph" in js
    assert "'/dtwin/reasoning/inferred'" in js
    assert "method: 'DELETE'" in js
    assert "showNotification" in js
    assert "checkTripleStoreStatus(true)" in js


def test_confirmation_loads_and_names_combined_materialized_count():
    js = _read("src/front/static/query/js/query-purge-inferences.js")
    assert "method: 'GET'" in js
    assert "materialized_inference_count" in js
    assert "reasoning and cohorts" in js


def test_dtwin_loads_shared_purge_script_once():
    html = _read("src/front/templates/dtwin.html")
    assert html.count("query/js/query-purge-inferences.js") == 1


def test_review_header_omits_purge_kebab_and_domain_does_not_load_purge_script():
    review = _read("src/front/templates/partials/domain/_domain_review.html")
    header = review.split('review-page-actions', 1)[1].split('id="reviewPageTabs"', 1)[0]
    assert '_build_more_actions.html' not in header
    assert 'reviewMoreActionsBtn' not in header

    domain_html = _read("src/front/templates/domain.html")
    assert "query/js/query-purge-inferences.js" not in domain_html


def test_review_workflow_uses_prepared_wording_and_shows_serve_rules_slot():
    review_html = _read("src/front/templates/partials/domain/_domain_review.html")
    review_js = _read("src/front/static/domain/js/domain-review.js")
    checklist_js = _read("src/front/static/domain/js/domain-review-checklist.js")
    serve_js = _read("src/front/static/domain/js/domain-review-serve.js")
    assert 'id="reviewServeRulesSlot"' in review_html
    assert 'id="reviewOverridesSlot"' not in review_html
    assert "Knowledge Graph built" not in review_js
    assert "Knowledge Graph built" not in checklist_js
    assert "'Graph instantiated'" in (review_js + "\n" + checklist_js)
    assert "reviewServeRulesSlot" in serve_js
    assert "/ontology/?section=if-then" in serve_js


def test_purge_waits_for_its_background_task():
    js = _read("src/front/static/query/js/query-purge-inferences.js")
    assert "waitForTask(data.task_id)" in js
    assert "task.result" in js


def test_purge_shows_spinner_while_busy():
    js = _read("src/front/static/query/js/query-purge-inferences.js")
    assert "spinner-border spinner-border-sm" in js
    assert "ob-dbx-menu-toggle" in js
    assert "aria-busy" in js
    assert "obOriginalHtml" in js


def test_publication_rules_modal_and_ontology_toggles_removed():
    review_html = _read("src/front/templates/partials/domain/_domain_review.html")
    domain_html = _read("src/front/templates/domain.html")
    serve_js = _read("src/front/static/domain/js/domain-review-serve.js")
    if_then_js = _read("src/front/static/ontology/js/ontology-if-then.js")
    br_js = _read("src/front/static/ontology/js/ontology-business-rules.js")

    assert 'id="serveRulesModal"' in review_html
    assert 'tree_id="serveRulesPhaseTree"' in review_html
    assert '_inference_phase_tree.html' in review_html
    assert 'phase-tree.js' in domain_html
    assert 'query-reasoning.css' in domain_html
    assert "url(current.ctx, 'serve-rules')" in serve_js
    assert 'btnConfigureServeRules' in serve_js

    # Toggles removed from Simple & Complex rule cards on /ontology/?section=if-then.
    assert "onToggle:" not in if_then_js
    assert "onToggle: () => this._toggleEnabled" not in br_js
