"""Structural contracts for the shared LLM endpoint picker."""

import json
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]


def _read(relative: str) -> str:
    return (REPO_ROOT / relative).read_text(encoding="utf-8")


def test_shared_picker_is_loaded_from_base():
    base = _read("src/front/templates/base.html")
    assert "partials/layout/llm_endpoint_picker_modal.html" in base
    assert "global/js/llm-endpoint-picker.js" in base
    assert "global/css/llm-endpoint-picker.css" in base


def test_domain_llm_uses_hidden_name_and_kind():
    html = _read("src/front/templates/partials/domain/_domain_information.html")
    assert 'id="domainLlmEndpoint"' in html
    assert 'id="domainLlmEndpointKind"' in html
    assert 'id="domainLlmBrowse"' in html
    assert 'id="domainLlmEndpointDisplay"' in html


def test_picker_gateway_group_precedes_serving_group():
    html = _read(
        "src/front/templates/partials/layout/llm_endpoint_picker_modal.html"
    )
    assert html.index("llmGatewayList") < html.index("llmServingList")
    assert 'id="llmEndpointSearch"' in html
    assert 'id="llmEndpointRefresh"' in html


def test_picker_exposes_shared_api_and_renders_api_values_safely():
    js = _read("src/front/static/global/js/llm-endpoint-picker.js")
    assert "window.openLlmEndpointPicker" in js
    assert "textContent" in js
    assert "/mapping/wizard/llm-endpoints" in js
    assert "ai_gateway" in js
    assert "serving" in js


def test_domain_and_new_domain_persist_endpoint_kind():
    navbar = _read("src/front/static/global/js/navbar.js")
    domain = _read("src/front/static/domain/js/domain.js")
    utils = _read("src/front/static/global/js/utils.js")
    assert "llm_endpoint_kind" in navbar
    assert "llm_endpoint_kind" in domain
    assert "openLlmEndpointPicker" in utils
    assert "llm_endpoint_kind" in utils


def test_late_domain_info_fetch_cannot_overwrite_a_user_selection():
    js = _read("src/front/static/domain/js/domain-information.js")
    assert "nameInput.dataset.userEdited = '1'" in js
    assert "!llmNameInput.dataset.userEdited" in js


def test_picker_layers_above_parent_modal_and_owns_escape():
    modal = _read("src/front/templates/partials/layout/llm_endpoint_picker_modal.html")
    css = _read("src/front/static/global/css/llm-endpoint-picker.css")
    js = _read("src/front/static/global/js/llm-endpoint-picker.js")
    assert "llm-endpoint-picker-modal" in modal
    assert ".llm-endpoint-picker-modal" in css
    assert ".llm-endpoint-picker-backdrop" in css
    assert "event.stopImmediatePropagation()" in js
    assert "document.addEventListener('keydown', onPickerKeydown, true)" in js


def test_picker_keeps_last_row_clear_of_footer():
    modal = _read("src/front/templates/partials/layout/llm_endpoint_picker_modal.html")
    assert 'class="modal-body pb-4"' in modal


def test_picker_toolbar_stacks_on_mobile():
    modal = _read("src/front/templates/partials/layout/llm_endpoint_picker_modal.html")
    css = _read("src/front/static/global/css/llm-endpoint-picker.css")
    assert "llm-picker-toolbar" in modal
    assert 'placeholder="Search models or endpoints"' in modal
    assert "@media (max-width: 575.98px)" in css
    assert "flex-direction: column" in css


def _open_picker(current: dict, restricted: bool) -> dict:
    """Open the picker in Node against a stubbed DOM; return the notice state."""
    script = REPO_ROOT / "src/front/static/global/js/llm-endpoint-picker.js"
    payload = {
        "success": True,
        "restricted": restricted,
        "endpoints": [{"name": "ep-ok", "kind": "serving"}],
    }
    harness = f"""
const fs = require('fs');
const vm = require('vm');
const make = () => {{
    const classes = new Set(['d-none']);
    return {{
        dataset: {{}}, value: '', textContent: '', addEventListener() {{}},
        replaceChildren() {{}}, appendChild() {{}},
        classList: {{
            add: (c) => classes.add(c), remove: (c) => classes.delete(c),
            contains: (c) => classes.has(c),
        }},
    }};
}};
const nodes = {{}};
const context = {{
    console,
    document: {{
        getElementById: (id) => (nodes[id] ||= make()),
        createElement: make, addEventListener() {{}},
        querySelectorAll: () => [],
    }},
    bootstrap: {{ Modal: {{ getOrCreateInstance: () => ({{ show() {{}}, hide() {{}} }}) }} }},
    fetch: async () => ({{ ok: true, json: async () => ({json.dumps(payload)}) }}),
}};
context.window = context;
vm.createContext(context);
vm.runInContext(fs.readFileSync({json.dumps(str(script))}, 'utf8'), context);
context.openLlmEndpointPicker({json.dumps(current)});
setTimeout(() => {{
    const notice = nodes.llmEndpointDisallowedNotice;
    process.stdout.write(JSON.stringify({{
        visible: !notice.classList.contains('d-none'),
        text: notice.textContent,
        status: nodes.llmEndpointPickerStatus.textContent,
    }}));
}}, 20);
"""
    result = subprocess.run(
        ["node", "-e", harness], check=True, capture_output=True, text=True
    )
    return json.loads(result.stdout)


def test_picker_warns_when_the_current_llm_is_no_longer_allowed():
    out = _open_picker({"name": "ep-old", "kind": "serving"}, restricted=True)
    assert out["visible"] is True
    assert "ep-old" in out["text"]
    assert "restricted" in out["status"]


@pytest.mark.parametrize(
    ("current", "restricted"),
    [
        ({"name": "ep-ok", "kind": "serving"}, True),
        ({"name": "", "kind": ""}, True),
        # Not discovered, but no allowlist: the admin did not block it.
        ({"name": "ep-old", "kind": "serving"}, False),
    ],
)
def test_picker_does_not_warn_otherwise(current, restricted):
    assert _open_picker(current, restricted)["visible"] is False
