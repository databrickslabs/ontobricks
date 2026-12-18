"""Frontend contracts for adjacency-only refresh actions."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
BUILD_HTML = REPO_ROOT / "src/front/templates/partials/dtwin/_query_build.html"
SYNC_JS = REPO_ROOT / "src/front/static/query/js/query-sync.js"
SERVE_HTML = REPO_ROOT / "src/front/templates/partials/domain/_domain_serve.html"
DBX_JS = REPO_ROOT / "src/front/static/query/js/query-databricks-build.js"
REVIEW_JS = REPO_ROOT / "src/front/static/domain/js/domain-review.js"
REVIEW_SERVE_JS = REPO_ROOT / "src/front/static/domain/js/domain-review-serve.js"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


class TestAdjacencyButtonsExist:
    """The search cache is managed at Serve, so Prepare carries no cache buttons."""

    def test_prepare_page_has_no_cache_tab_or_refresh_buttons(self):
        html = _read(BUILD_HTML)
        assert 'id="buildPaneCache"' not in html
        assert 'id="syncAdjacencyRefreshBtn"' not in html
        assert 'id="dbxAdjacencyRefreshBtn"' not in html
        assert ">Refresh cache" not in html
        assert ">Refresh adjacency" not in html

    def test_dbx_js_keeps_the_null_safe_refresh_binding(self):
        js = _read(DBX_JS)
        assert "js-dbx-adjacency-refresh" in js
        assert "startDatabricksAdjacencyRefresh" in js
        assert "document.getElementById('dbxAdjacencyRefreshBtn')?." in js

    def test_serve_page_offers_refresh_serve(self):
        html = _read(SERVE_HTML)
        assert "Refresh serve" in html


class TestAdjacencyRefreshFlow:
    def test_sync_js_posts_to_endpoint_and_polls_tasks(self):
        js = _read(SYNC_JS)
        assert "const ADJ_REFRESH_TASK_KEY = 'ontobricks_adjacency_refresh_task';" in js
        assert "fetch('/dtwin/adjacency/refresh'" in js
        assert "fetch(`/tasks/${taskId}`" in js
        assert "sessionStorage.setItem(ADJ_REFRESH_TASK_KEY, data.task_id);" in js

    def test_databricks_js_disables_while_running_and_without_graph(self):
        js = _read(DBX_JS)
        assert "dbxAdjacencyRefreshRunning" in js
        assert "dbxBuildRunning || dbxAdjacencyRefreshRunning" in js
        assert "dbxGraphHasData" in js

    def test_sync_visibility_is_explicitly_lakebase_only(self):
        sync_js = _read(SYNC_JS)
        assert "return backend === 'lakebase';" in sync_js

    def test_lakehouse_resume_checks_task_status_before_polling(self):
        dbx_js = _read(DBX_JS)
        assert "async function checkAndResumeDatabricksTask(" in dbx_js
        assert "const resp = await fetch('/tasks/' + encodeURIComponent(taskId)" in dbx_js
        assert "if (task.status === 'running' || task.status === 'pending')" in dbx_js

    def test_lakehouse_refresh_polling_never_overlaps_requests(self):
        dbx_js = _read(DBX_JS)
        refresh_polling = dbx_js.split(
            "function pollDatabricksAdjacencyTask(taskId) {", 1
        )[1].split("function _finishDbxBuild(task) {", 1)[0]

        assert "setInterval(" not in refresh_polling
        assert "async function pollOnce()" in refresh_polling
        assert "setTimeout(pollOnce, 1500);" in refresh_polling

    def test_databricks_button_stays_hidden_outside_lakehouse_backend(self):
        dbx_js = _read(DBX_JS)
        fn = dbx_js.split("function _updateDbxAdjacencyButton()", 1)[1].split(
            "function _applyDbxStorageKind", 1
        )[0]
        assert "backend === 'databricks'" in fn
        assert "classList.add('d-none')" in fn
        assert "js-dbx-adjacency-refresh" in fn


class TestWorkflowHeaderRefreshServe:
    """Published versions expose Refresh serve in the Workflow header, not duplicated in the Serve card."""

    def test_workflow_header_renders_refresh_serve_cta(self):
        js = _read(REVIEW_JS)
        assert "if (a.can_serve_refresh)" in js
        assert "btn('serve_refresh', 'btn-primary', 'arrow-repeat', 'Refresh Backend', serving)" in js
        assert "if (action === 'serve_refresh')" in js
        assert "window.ReviewServe.refresh()" in js

    def test_workflow_header_disables_all_actions_while_serving(self):
        js = _read(REVIEW_JS)
        assert "const serving = Boolean(d.serve && d.serve.status === 'serving' && d.serve.active);" in js
        assert "function setActionButtonsDisabled(disabled)" in js
        assert "setActionButtonsDisabled(true);" in js

    def test_serve_card_exports_refresh_without_duplicate_button(self):
        js = _read(REVIEW_SERVE_JS)
        assert "btnServeRefresh" not in js
        assert "document.querySelectorAll('#reviewActions [data-review-action]')" in js
        assert "window.ReviewServe = { render, watch, stateBadge, refresh };" in js


class TestOntologyViewerEditLink:
    """The Playground Ontology Viewer offers an Edit in Studio button gated to writable sessions."""

    def test_ontology_viewer_has_gated_edit_in_studio_link(self):
        viewer_js = _read(
            REPO_ROOT / "src/front/static/query/js/query-ontology-viewer.js"
        )
        assert 'id="ontologyViewerEditBtn"' in viewer_js
        assert 'href="/ontology/?section=map"' in viewer_js
        assert "function _canEditOntology()" in viewer_js
        assert "hasDomainRole('editor')" in viewer_js
        assert 'data-requires="editor"' not in viewer_js


class TestStudioOverviewPlaygroundShortcuts:
    """Studio Ontology Overview pane exposes Explorer/Query/Chat links when context is prepared."""

    def test_studio_overview_renders_playground_shortcuts_gated_on_is_prepared(self):
        js = _read(
            REPO_ROOT / "src/front/static/ontology/js/ontology-shared-panels.js"
        )
        assert "function _fetchContextPlaygroundReady()" in js
        assert "data.domain && data.domain.info" in js
        assert "info.is_prepared" in js
        assert 'data-role="playground-shortcuts"' in js
        assert 'href="/dtwin/?section=sigmagraph"' in js
        assert 'href="/dtwin/?section=graphql"' in js
        assert 'href="/dtwin/?section=chat"' in js
        assert '<div data-role="incoming-list">' in js



