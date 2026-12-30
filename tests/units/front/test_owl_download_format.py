"""Ontology → General → OWL tab previews, copies and downloads Turtle or JSON-LD."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

_TEMPLATE = Path("src/front/templates/partials/ontology/_ontology_owl_content.html")
_JS = Path("src/front/static/ontology/js/ontology-owl-content.js")
_CORE_JS = Path("src/front/static/global/js/ontology-core.js")
_INFO_JS = Path("src/front/static/ontology/js/ontology-information.js")
_ROUTER = Path("src/api/routers/internal/ontology.py")


def test_template_offers_turtle_and_jsonld_formats():
    html = _TEMPLATE.read_text(encoding="utf-8")
    assert 'id="owlDownloadFormat"' in html
    assert '<option value="turtle" selected>' in html
    assert '<option value="json-ld">' in html


def test_template_keeps_download_and_preview_ids():
    html = _TEMPLATE.read_text(encoding="utf-8")
    assert 'id="downloadOwl"' in html
    assert 'id="copyOwl"' in html
    assert 'id="owlPreview"' in html


def test_js_format_change_regenerates_the_preview():
    js = _JS.read_text(encoding="utf-8")
    change_idx = js.index("getElementById('owlDownloadFormat')?.addEventListener('change'")
    assert "autoGenerateOwl()" in js[change_idx : change_idx + 200]


def test_js_preview_hook_fetches_jsonld_from_export_endpoint():
    js = _JS.read_text(encoding="utf-8")
    assert "window.applyOwlPreviewFormat = applyOwlPreviewFormat" in js
    assert "/ontology/export-owl?format=json-ld" in js
    assert "result.owl_content" in js
    assert "preview.value = result.owl_content" in js


def test_core_calls_preview_hook_after_session_sync():
    core = _CORE_JS.read_text(encoding="utf-8")
    sync_idx = core.index("await saveConfigToSession();")
    hook_idx = core.index("window.applyOwlPreviewFormat()")
    assert sync_idx < hook_idx


def test_js_download_uses_extension_and_mime_of_displayed_format():
    js = _JS.read_text(encoding="utf-8")
    assert "'.jsonld'" in js
    assert "'application/ld+json'" in js
    assert "'.ttl'" in js
    assert "'text/turtle'" in js


def test_js_refuses_copy_and_download_while_validation_errors_are_shown():
    js = _JS.read_text(encoding="utf-8")
    assert "classList.contains('owl-error')" in js
    assert "_validOwlPreviewText('copy')" in js
    assert "_validOwlPreviewText('download')" in js


def test_export_menu_stays_turtle_whatever_the_preview_shows():
    js = _JS.read_text(encoding="utf-8")
    info = _INFO_JS.read_text(encoding="utf-8")
    assert "function getOwlTurtleContent()" in js
    assert info.count("getOwlTurtleContent()") == 2
    assert "document.getElementById('owlPreview').value" not in info.split(
        "function exportOwlToLocal()"
    )[1]


def test_export_owl_endpoint_accepts_jsonld_format():
    router = _ROUTER.read_text(encoding="utf-8")
    assert '@router.get("/export-owl")' in router
    assert '"json-ld"' in router
