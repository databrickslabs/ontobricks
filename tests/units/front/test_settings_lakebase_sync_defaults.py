"""Settings → Lakebase Bulk loading defaults and the incremental Refresh serve choice."""

from pathlib import Path
import re


REPO_ROOT = Path(__file__).resolve().parents[3]
SETTINGS_JS = REPO_ROOT / "src/front/static/config/js/settings.js"
SETTINGS_TEMPLATE = REPO_ROOT / "src/front/templates/settings.html"


def _mode_select_html() -> str:
    html = SETTINGS_TEMPLATE.read_text(encoding="utf-8")
    start = html.index('id="lakebaseSyncMode"')
    return html[start : html.index("</select>", start)]


def _schedule_select_html() -> str:
    html = SETTINGS_TEMPLATE.read_text(encoding="utf-8")
    start = html.index('id="lakebaseSyncTableMode"')
    return html[start : html.index("</select>", start)]


def test_managed_sync_is_first_and_selected() -> None:
    block = _mode_select_html()
    managed = block.index('value="managed_synced"')
    app = block.index('value="app_managed"')
    assert managed < app
    assert "selected" in block[managed:app]


def test_bulk_loading_copy_recommends_managed_sync() -> None:
    html = SETTINGS_TEMPLATE.read_text(encoding="utf-8")
    pane = html.split('id="lkpane-bulk"', 1)[1].split('id="lkpane-', 1)[0]
    assert "Managed sync</strong> is the recommended path" in pane
    assert "Most workspaces start with" not in pane
    assert "(default)" not in pane


def test_schedule_offers_snapshot_and_incremental() -> None:
    block = _schedule_select_html()
    assert 'value="snapshot" selected' in block
    assert 'value="triggered"' in block
    assert 'value="continuous"' not in block
    html = SETTINGS_TEMPLATE.read_text(encoding="utf-8")
    assert "Change Data Feed" in html


def test_apply_from_config_proposes_managed_sync_when_unset() -> None:
    js = SETTINGS_JS.read_text(encoding="utf-8")
    assert (
        "syncModeEl.value = (o.sync_mode === 'app_managed') "
        "? 'app_managed' : 'managed_synced'"
    ) in js
    assert (
        "(o.sync_mode === 'managed_synced') ? 'managed_synced' : 'app_managed'"
        not in js
    )
    assert (
        "if (stEl) stEl.value = (o.sync_table_mode === 'triggered') "
        "? 'triggered' : 'snapshot';"
    ) in js
    assert (
        "o.sync_table_mode = (stEl.value === 'triggered') ? 'triggered' : 'snapshot';"
    ) in js


def test_refresh_serve_asks_how_an_incremental_sync_refreshes() -> None:
    js = (SETTINGS_JS.parents[2] / "domain" / "js" / "domain-serve.js").read_text(
        encoding="utf-8"
    )
    assert "reviewUrl('serve-refresh-plan')" in js
    assert "body: JSON.stringify({ sync_refresh: syncRefresh })" in js
    html = (
        REPO_ROOT / "src/front/templates/partials/domain/_domain_serve.html"
    ).read_text(encoding="utf-8")
    for choice in ("auto", "incremental", "full"):
        radio = f'id="serveRefresh{choice.title()}" value="{choice}"'
        assert f'name="serveRefreshChoice"\n{" " * 27}{radio}' in html


def test_refresh_serve_button_is_busy_while_the_plan_loads() -> None:
    js = (SETTINGS_JS.parents[2] / "domain" / "js" / "domain-serve.js").read_text(
        encoding="utf-8"
    )
    body = js[js.index("async function refreshServe()") :]
    assert body.index("setRefreshBusy(btn, true)") < body.index("await loadRefreshPlan()")
    assert body.index("await loadRefreshPlan()") < body.index("setRefreshBusy(btn, false)")


def test_lakebase_loading_banner_has_no_alert_background_or_border() -> None:
    html = SETTINGS_TEMPLATE.read_text(encoding="utf-8")
    for banner_id in ("lakebaseSectionBanner", "deltaSectionBanner", "neo4jSectionBanner"):
        match = re.search(rf'<div\b[^>]*id="{banner_id}"[^>]*>', html)
        assert match is not None, f"Missing {banner_id}"
        tag = match.group(0)
        assert "alert" not in tag, f"{banner_id} should not have alert class"
        assert "border" not in tag.replace("spinner-border", ""), (
            f"{banner_id} should not have border class"
        )


def test_teams_loading_spinner_has_no_border_or_background() -> None:
    teams_template = (
        REPO_ROOT / "src/front/templates/partials/settings/_settings_teams.html"
    ).read_text(encoding="utf-8")
    teams_css = (
        REPO_ROOT / "src/front/static/registry/css/registry-teams.css"
    ).read_text(encoding="utf-8")
    assert 'class="teams-matrix-wrapper is-loading"' in teams_template
    rule = re.search(
        r"\.teams-matrix-wrapper\.is-loading\s*\{([^}]*)\}",
        teams_css,
    ) or re.search(
        r"\.teams-matrix-wrapper:has\(\.spinner-border\)[^{]*\{([^}]*)\}",
        teams_css,
    )
    assert rule is not None
    assert "border: none" in rule.group(1)
    assert "background: transparent" in rule.group(1)


