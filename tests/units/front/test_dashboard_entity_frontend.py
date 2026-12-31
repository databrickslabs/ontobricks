"""Front-end dashboard opening goes through the server URL builder (#264)."""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
JS_DIR = ROOT / "src/front/static"
DASHBOARD_JS = JS_DIR / "query/js/query-dashboard.js"
EMBED = "https://h.com/embed/dashboardsv3/01ef?o=1&f_p1~w1=C-1"


def _open_entity_dashboard_source() -> str:
    text = DASHBOARD_JS.read_text(encoding="utf-8")
    match = re.search(r"^async function openEntityDashboard\(.*?^}", text, re.S | re.M)
    assert match, "openEntityDashboard not found in query-dashboard.js"
    return match.group(0)


def _run(response: dict) -> dict:
    """Run openEntityDashboard in Node with fetch, modal and notification stubs."""
    script = f"""
const calls = {{ fetch: [], modal: [], notify: [] }};
const RESPONSE = {json.dumps(response)};
globalThis.fetch = async (url) => {{
    calls.fetch.push(url);
    return {{ ok: true, status: 200, json: async () => RESPONSE }};
}};
globalThis.openDashboardModal = (...args) => calls.modal.push(args);
globalThis.showNotification = (...args) => calls.notify.push(args);
console.warn = () => {{}};
console.error = () => {{}};
{_open_entity_dashboard_source()}
openEntityDashboard({{ dataset: {{ uri: 'http://x/Customer/C-1', class: 'Customer', id: 'C-1' }} }})
    .then(() => process.stdout.write(JSON.stringify(calls)));
"""
    result = subprocess.run(
        ["node", "-e", script], capture_output=True, text=True, timeout=30
    )
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")


@needs_node
def test_opens_the_server_embed_url_for_the_entity():
    calls = _run({"success": True, "dashboard": {"embed_url": EMBED}})
    assert calls["modal"] == [[EMBED, "Customer", "C-1"]]
    (url,) = calls["fetch"]
    assert url.startswith("/api/v1/digitaltwin/nodes/context?")
    assert "entity_uri=http%3A%2F%2Fx%2FCustomer%2FC-1" in url
    assert "include_dashboard=true" in url


@needs_node
def test_class_without_dashboard_shows_the_server_message():
    calls = _run({"success": True, "dashboard": None, "message": "No dashboard"})
    assert calls["modal"] == []
    assert calls["notify"] == [["No dashboard", "warning"]]


def test_no_client_side_url_builder_remains():
    """One URL-format implementation: the server's ``build_embed_url``."""
    offenders = [
        str(path.relative_to(ROOT))
        for path in JS_DIR.rglob("*.js")
        if "buildDashboardUrl" in path.read_text(encoding="utf-8")
    ]
    assert offenders == []


def test_call_sites_use_the_server_resolved_dashboard():
    details = (JS_DIR / "query/js/query-entity-details.js").read_text(encoding="utf-8")
    graph = (JS_DIR / "query/js/query-sigmagraph.js").read_text(encoding="utf-8")
    assert 'onclick="openEntityDashboard(this)"' in details
    assert 'onclick="openEntityDashboard(this)"' in graph
    assert "openEntityDashboard(nodeItem)" in graph
