"""Graph -> Build: Auto-Map runs in one click (async, trigger disabled with a spinner)."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
SYNC_HTML = REPO_ROOT / "src/front/templates/partials/dtwin/_query_sync.html"
DBX_JS = REPO_ROOT / "src/front/static/query/js/query-databricks-build.js"
DIAG_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-diagnostics.js"
AUTO_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-autoassign.js"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_build_page_triggers_run_auto_map_directly():
    sync = _read(SYNC_HTML)
    dbx = _read(DBX_JS)
    for source in (sync, dbx):
        assert "AutoAssignModule.runFromPage()" in source
        assert "data-automap-run" in source
        # No Build-page trigger opens the confirmation dialog any more.
        assert "AutoAssignModule.open()" not in source


def test_run_from_page_reuses_start_and_checks_metadata_first():
    js = _read(AUTO_JS)
    body = js.split("runFromPage: async function", 1)[1].split("\n    },\n", 1)[0]
    assert "this.isRunning" in body
    assert "await this.ensureLoaded()" in body
    assert "await this.refreshMappingConfig()" in body
    assert "await this.checkMetadataQuality()" in body
    assert "this._metadataMissing" in body
    assert "this._setPreparing(false)" in body
    assert "await this.start()" in body
    assert "_setPageTriggersBusy(true)" in body


def test_start_reports_whether_a_task_was_submitted():
    js = _read(AUTO_JS)
    body = js.split("start: async function", 1)[1].split("startPartial: async function", 1)[0]
    assert "return true;" in body
    assert body.count("return false;") >= 4


def test_page_triggers_are_disabled_with_a_spinner_until_the_run_ends():
    js = _read(AUTO_JS)
    assert "_setPageTriggersBusy: function" in js
    assert "syncPageTriggers: function" in js
    assert "spinner-border" in js.split("_applyPageTriggerState: function", 1)[1][:900]
    monitor = js.split("monitorTask: async function", 1)[1].split("    start: async function", 1)[0]
    # completed, failed, cancelled and monitoring error all release the triggers.
    assert monitor.count("this._finishPageRun()") >= 4


def test_build_card_rerender_keeps_the_busy_state_and_finish_refreshes_readiness():
    dbx = _read(DBX_JS)
    assert "AutoAssignModule.syncPageTriggers" in dbx
    auto = _read(AUTO_JS)
    finish = auto.split("_finishPageRun: function", 1)[1].split("\n    },\n", 1)[0]
    assert "loadDatabricksBuildInfo" in finish
    assert "loadSyncInfo" in finish


def test_diagnostics_nothing_mapped_runs_auto_map_in_one_click_too():
    js = _read(DIAG_JS)
    assert "AutoAssignModule.runFromPage()" in js
    assert "AutoAssignModule.open()" not in js
