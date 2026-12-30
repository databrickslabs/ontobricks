"""Contract tests for the Apply button on the Configuration and Context Backend pages."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
INFORMATION = REPO_ROOT / "src/front/templates/partials/domain/_domain_information.html"
SERVE = REPO_ROOT / "src/front/templates/partials/domain/_domain_serve.html"
DOMAIN_JS = REPO_ROOT / "src/front/static/domain/js/domain.js"


def test_both_pages_expose_an_apply_button_in_the_header():
    for page in (INFORMATION, SERVE):
        html = page.read_text(encoding="utf-8")
        header = html[html.index('class="section-header'):]
        header = header[: header.index("</div>\n\n")]
        assert "js-domain-apply" in header, page.name
        # Follows the read-only state of older versions like the other fields.
        assert "domain-editable" in header, page.name


def test_apply_button_is_wired_to_the_shared_save_and_reports_success():
    js = DOMAIN_JS.read_text(encoding="utf-8")
    assert ".js-domain-apply" in js
    body = js[js.index("async function applyDomainChanges(btn)"):]
    body = body[: body.index("\n}")]
    assert "await saveDomainInfo()" in body
    assert "ServePage.load(true)" in body
    save = js[js.index("async function saveDomainInfo()"):]
    save = save[: save.index("async function applyDomainChanges")]
    assert "return true;" in save
