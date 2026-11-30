"""Batch Auto-Map submit buttons show a spinner and are disabled while the job is sent."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
AUTO_JS = REPO_ROOT / "src/front/static/mapping/js/mapping-autoassign.js"


def _method(js: str, name: str) -> str:
    start = js.index(f"    {name}: async function(")
    return js[start : js.index("\n    },", start)]


def test_busy_helper_swaps_in_a_spinner_and_restores_the_button():
    js = AUTO_JS.read_text(encoding="utf-8")
    start = js.index("    _setButtonBusy: function(")
    helper = js[start : js.index("\n    },", start)]
    assert "spinner-border spinner-border-sm" in helper
    assert "btn.disabled = true;" in helper
    assert "btn.innerHTML = this._busyButtons[id].html;" in helper
    assert "btn.disabled = this._busyButtons[id].disabled;" in helper


def test_start_and_reassign_show_the_spinner_and_always_restore_it():
    js = AUTO_JS.read_text(encoding="utf-8")
    for method, button in (("start", "startAutoAssignBtn"), ("startPartial", "reassignAttrsBtn")):
        body = _method(js, method)
        busy = body.index(f"this._setButtonBusy('{button}', true);")
        fetch = body.index("fetch('/mapping/auto-assign/start'")
        assert busy < fetch, f"{method}: spinner must be shown before the request"
        assert f"finally {{\n            this._setButtonBusy('{button}', false);" in body, method
