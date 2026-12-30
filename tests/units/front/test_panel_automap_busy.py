"""The footer Auto-Map button of the mapping panel stays busy until the agent result is saved."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
DESIGN_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-design.js"


def _function(js: str, header: str) -> str:
    start = js.index(header)
    return js[start : js.index("\n}\n", start)]


def test_button_state_follows_the_item_in_the_panel():
    js = DESIGN_JS.read_text(encoding="utf-8")
    render = _function(js, "function _renderAutoMapPanelButton() {")
    assert "_autoMapRunning.has(currentPanelUri)" in render
    assert "btn.disabled = running || window.isActiveVersion === false;" in render
    assert "querySelector('.spinner-border')?.classList.toggle('d-none', !running)" in render
    # Claiming or releasing the panel re-syncs the button.
    assert "_renderAutoMapPanelButton();" in _function(js, "function claimMappingPanel(")
    assert "_renderAutoMapPanelButton();" in _function(js, "function releaseMappingPanel(")


def test_button_stays_busy_until_the_result_is_saved():
    js = DESIGN_JS.read_text(encoding="utf-8")
    body = _function(js, "async function autoMapPanel() {")
    add = body.index("_autoMapRunning.add(targetUri);")
    submit = body.index("_startSingleAutoAssign(targetType, item)")
    poll = body.index("_pollAndSaveResult(taskId, targetType, targetUri, item.name).finally(")
    release = body.index("_autoMapRunning.delete(targetUri);", poll)
    assert add < submit < poll < release
    # Not re-enabled when the submit returns: only the poll's completion releases it.
    assert "finally {\n        spinner" not in body
    assert "btn.disabled = (window.isActiveVersion === false)" not in body
