"""Contract tests for the Publication Workflow → Objects tab markup and loader wiring."""

import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
REVIEW_HTML = (ROOT / "src/front/templates/partials/domain/_domain_review.html").read_text(encoding="utf-8")
BUILD_HTML = (ROOT / "src/front/templates/partials/dtwin/_query_build.html").read_text(encoding="utf-8")
OBJECTS_HTML = (ROOT / "src/front/templates/partials/domain/_domain_review_objects.html").read_text(encoding="utf-8")
DOMAIN_HTML = (ROOT / "src/front/templates/domain.html").read_text(encoding="utf-8")
DTWIN_HTML = (ROOT / "src/front/templates/dtwin.html").read_text(encoding="utf-8")
OBJECTS_JS = (ROOT / "src/front/static/domain/js/domain-review-objects.js").read_text(encoding="utf-8")
REVIEW_CSS = (ROOT / "src/front/static/domain/css/domain-review.css").read_text(encoding="utf-8")
REVIEW_JS = (ROOT / "src/front/static/domain/js/domain-review.js").read_text(encoding="utf-8")
RUNS_JS = (ROOT / "src/front/static/domain/js/domain-runs.js").read_text(encoding="utf-8")


def test_review_page_has_workflow_objects_and_audit_tabs():
    assert 'class="nav nav-tabs ob-tabs nav-fill" id="reviewPageTabs"' in REVIEW_HTML
    assert 'id="reviewTabWorkflowBtn"' in REVIEW_HTML
    assert 'id="reviewTabObjectsBtn"' in REVIEW_HTML
    assert REVIEW_HTML.index('id="reviewTabObjectsBtn"') > REVIEW_HTML.index('id="reviewTabWorkflowBtn"')
    assert REVIEW_HTML.index('id="reviewPaneObjects"') > REVIEW_HTML.index('id="reviewPaneWorkflow"')
    assert REVIEW_HTML.index('id="reviewTabAuditBtn"') > REVIEW_HTML.index('id="reviewTabObjectsBtn"')
    assert REVIEW_HTML.index('id="reviewPaneAudit"') > REVIEW_HTML.index('id="reviewPaneObjects"')
    assert 'partials/domain/_domain_review_objects.html' in REVIEW_HTML
    # Every tab carries an icon and aria wiring (frontend design contract).
    for pane in ("reviewPaneWorkflow", "reviewPaneObjects", "reviewPaneAudit"):
        assert f'data-bs-target="#{pane}"' in REVIEW_HTML
        assert f'aria-controls="{pane}"' in REVIEW_HTML
    assert '<i class="bi bi-patch-check me-1"></i>Workflow' in REVIEW_HTML
    assert '<i class="bi bi-table me-1"></i>Objects' in REVIEW_HTML
    assert '<i class="bi bi-clock-history me-1"></i>Audit' in REVIEW_HTML


def test_workflow_tab_holds_the_whole_review_content():
    workflow, objects = REVIEW_HTML.split('id="reviewPaneObjects"', 1)
    for hook in (
        "reviewBody",
        "reviewLifecycleSlot",
        "reviewReadiness",
        "reviewTeam",
        "reviewServeSlot",
    ):
        assert f'id="{hook}"' in workflow, hook
        assert f'id="{hook}"' not in objects, hook


def test_objects_tab_left_the_prepare_page():
    assert "buildTabObjectsBtn" not in BUILD_HTML
    assert "buildPaneObjects" not in BUILD_HTML
    assert "_build_objects.html" not in BUILD_HTML
    assert "query-build-objects.js" not in DTWIN_HTML
    assert "buildTabObjectsBtn" not in RUNS_JS
    assert "'objects'" not in RUNS_JS


def test_review_tabs_follow_the_url_and_hide_the_status_refresh_on_objects():
    assert "function showReviewTab(tab)" in REVIEW_JS
    assert "reviewTabObjectsBtn" in REVIEW_JS
    assert "searchParams.set('tab', name)" in REVIEW_JS
    assert "classList.toggle('d-none', name === 'objects')" in REVIEW_JS
    assert "'sidebarSectionChanged'" in REVIEW_JS


@pytest.mark.parametrize(
    "element_id",
    [
        "reviewObjectsReloadBtn",
        "reviewObjectsDeleteAllBtn",
        "reviewObjectsLoading",
        "reviewObjectsNotice",
        "reviewObjectsError",
        "reviewObjectsContent",
    ],
)
def test_objects_pane_exposes_hooks(element_id):
    assert f'id="{element_id}"' in OBJECTS_HTML


def test_delete_all_is_hidden_until_the_server_allows_drops():
    assert 'id="reviewObjectsDeleteAllBtn"' in OBJECTS_HTML
    button = OBJECTS_HTML.split('id="reviewObjectsDeleteAllBtn"', 1)[0].rsplit("<button", 1)[1]
    assert "d-none" in button


def test_script_is_loaded_before_the_review_script_and_fetches_objects():
    objects_tag = "domain/js/domain-review-objects.js"
    assert objects_tag in DOMAIN_HTML
    # Its tab listener must exist before domain-review.js can show the tab.
    assert DOMAIN_HTML.index(objects_tag) < DOMAIN_HTML.index("domain/js/domain-review.js")
    assert "/dtwin/build/objects" in OBJECTS_JS
    assert "shown.bs.tab" in OBJECTS_JS


def test_drop_buttons_are_gated_on_can_drop():
    assert "can_drop" in OBJECTS_JS
    assert "if (canDrop) actionCell.appendChild(dropButton(item))" in OBJECTS_JS


def test_drops_go_through_the_admin_settings_endpoints():
    for endpoint in (
        "/settings/graph-engine/drop-uc-object",
        "/settings/graph-engine/lakebase-drop-object",
        "/settings/graph-engine/neo4j-drop-label",
    ):
        assert endpoint in OBJECTS_JS


def test_group_by_toggle_defaults_to_usage():
    assert 'name="reviewObjectsGroupBy" id="reviewObjectsGroupByUsage"' in OBJECTS_HTML
    assert 'value="usage" autocomplete="off" checked' in OBJECTS_HTML
    assert 'id="reviewObjectsGroupBySource"' in OBJECTS_HTML
    assert "groupBy = 'usage'" in OBJECTS_JS


def test_usage_view_is_fed_by_server_usages():
    assert "usages: data.usages" in OBJECTS_JS or "data.usages || []" in OBJECTS_JS
    assert "buckets.get(item.usage)" in OBJECTS_JS


def test_objects_module_listens_to_its_review_tab():
    assert "el('reviewTabObjectsBtn')" in OBJECTS_JS


def test_objects_list_uses_the_work_list_template():
    # Same layout as Build → Runs: filter bar with search, row count, one
    # .ob-runs-table per group, sentence-case header row, no table-light band.
    assert 'class="ob-filter-search"' in OBJECTS_HTML
    assert 'id="reviewObjectsFilter"' in OBJECTS_HTML
    assert 'class="ob-runs-count" id="reviewObjectsCount"' in OBJECTS_HTML
    assert "table table-hover align-middle ob-runs-table mb-0" in OBJECTS_JS
    assert "table-light" not in OBJECTS_JS
    assert "ob-runs-table" in OBJECTS_JS


def test_objects_list_has_header_row_and_no_filled_badges():
    assert "function tableHead(columns)" in OBJECTS_JS
    assert "tableHead(['Kind', 'Name', 'State', ''])" in OBJECTS_JS
    assert "tableHead(['Kind', 'Name', 'Source', 'State', ''])" in OBJECTS_JS
    assert "KIND_BADGES" not in OBJECTS_JS
    assert "style.width" not in OBJECTS_JS


def test_objects_filter_is_bound_to_content_and_reapplied_on_render():
    assert "ObListFilter.bind(" in OBJECTS_JS
    assert "el('reviewObjectsContent'), el('reviewObjectsCount'), 'object'" in OBJECTS_JS
    assert OBJECTS_JS.count("applyFilter();") >= 2  # render + clearContent


def test_list_filter_counts_body_rows_only():
    list_filter = (ROOT / "src/front/static/global/js/list-filter.js").read_text(encoding="utf-8")
    assert "querySelectorAll('tbody > tr')" in list_filter


def test_header_hosts_actions_and_discussion_with_primary_cta_right_most():
    header, tabs = REVIEW_HTML.split('id="reviewPageTabs"', 1)
    assert "reviewBannerSlot" not in REVIEW_HTML
    assert "reviewBannerSlot" not in REVIEW_JS
    # Discussion is an icon-only utility button, left of the lifecycle actions.
    assert 'onto-discuss-btn' in header
    assert 'onclick="openDomainDiscussion()"' in header
    discuss = re.search(r"<button[^>]*onto-discuss-btn[^>]*>.*?</button>", header, flags=re.DOTALL)
    assert discuss and "Discussion<" not in discuss.group(0)
    assert header.index("onto-discuss-btn") < header.index('id="reviewActions"')
    assert 'id="reviewActions"' not in tabs


def test_submit_and_publish_are_primary_buttons_rendered_in_the_header():
    assert "btn('submit', 'btn-primary'" in REVIEW_JS
    assert "btn('publish', 'btn-primary'" in REVIEW_JS
    assert "getElementById('reviewActions')" in REVIEW_JS
    # Secondary actions come first so the filled CTA stays right-most.
    assert REVIEW_JS.index("btn('reopen'") < REVIEW_JS.index("btn('submit'")
    assert REVIEW_JS.index("btn('approve'") < REVIEW_JS.index("btn('publish'")


def test_serve_takes_two_thirds_on_the_left():
    workflow = REVIEW_HTML.split('id="reviewPaneObjects"', 1)[0]
    serve_col, side_col = workflow.split('<div class="col-lg-')[1:3]
    assert serve_col.startswith("8")
    assert 'id="reviewServeSlot"' in serve_col
    assert side_col.startswith("4")
    assert 'id="reviewReadiness"' in side_col
    assert 'id="reviewTeam"' in side_col


def test_audit_trail_has_its_own_tab():
    workflow, rest = REVIEW_HTML.split('id="reviewPaneObjects"', 1)
    audit = rest.split('id="reviewPaneAudit"', 1)[1]
    assert 'id="reviewTimelineSlot"' in audit
    assert 'id="reviewTimelineSlot"' not in workflow
    assert "audit" in REVIEW_JS and "reviewTabAuditBtn" in REVIEW_JS


def test_objects_to_be_created_is_collapsed_by_default():
    serve_js = (ROOT / "src/front/static/domain/js/domain-review-serve.js").read_text(encoding="utf-8")
    assert '<details class="review-serve-plan mt-3">' in serve_js
    assert 'review-serve-plan mt-3" open' not in serve_js


def test_header_keeps_the_action_cluster_on_the_title_row():
    """`.section-header.d-flex` wraps globally; the review header must stay single-row
    so the lifecycle actions sit right of the title, not under it."""
    header = REVIEW_HTML.split('<div class="card h-100">', 1)[0]
    assert 'class="section-header review-page-header d-flex' in header
    assert 'class="review-page-title"' in header
    assert "review-page-action-slot" in header and 'id="reviewActions"' in header
    assert "ms-auto" in header
    css = REVIEW_CSS
    assert ".section-header.d-flex.review-page-header {\n    flex-wrap: nowrap;" in css
    assert ".review-page-title {\n    flex: 1 1 0;\n    min-width: 16rem;" in css
    assert ".review-page-action-slot {\n    display: contents;" in css
