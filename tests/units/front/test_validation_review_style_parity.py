"""Context → General (validation) shares the visual grammar of Review → Workflow."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
HTML = REPO_ROOT / "src/front/templates/partials/domain/_domain_validation.html"
CSS = REPO_ROOT / "src/front/static/domain/css/domain-validation.css"
JS = REPO_ROOT / "src/front/static/domain/js/domain-validation.js"


def test_context_stage_workflow_reuses_lifecycle_flow_markup():
    html = HTML.read_text(encoding="utf-8")
    assert 'id="contextStagePipeline"' in html
    for cls in (
        "review-flow",
        "review-stage",
        "review-stage-badge",
        "review-stage-head",
        "review-stage-icon",
        "review-stage-label",
        "review-stage-desc",
        "review-stage-foot",
        "review-arrow",
        "review-arrow-label",
    ):
        assert cls in html, f"Expected shared lifecycle class {cls!r} in _domain_validation.html"


def test_validation_cards_match_review_card_structure():
    html = HTML.read_text(encoding="utf-8")
    assert "review-card" in html
    assert '<h6 class="card-title' in html
    assert 'class="card-header' not in html


def test_validation_css_uses_flat_db_tokens_without_legacy_stage_chrome():
    css = CSS.read_text(encoding="utf-8")
    assert "var(--db-radius-card)" in css
    assert "var(--db-border)" in css
    assert "linear-gradient(" not in css
    assert ".stage-pipeline" not in css
    assert ".stage-step {" not in css


def test_validation_js_drives_lifecycle_stage_states_and_arrows():
    js = JS.read_text(encoding="utf-8")
    assert "review-stage is-" in js
    assert "'current'" in js
    assert "'done'" in js
    assert "'todo'" in js
    assert "stageArrowPrepare" in js
    assert "stageArrowPublish" in js
    assert "stageArrowServe" in js
    assert "is-active" in js
    assert "_renderStageStateBadge(" in js
    assert "badge border bg-success-subtle text-dark border-success" in js


def test_publication_process_stage_includes_three_mini_status_boxes():
    html = HTML.read_text(encoding="utf-8")
    css = CSS.read_text(encoding="utf-8")
    js = JS.read_text(encoding="utf-8")

    assert ">Publication process<" in html
    assert 'id="stagePubMiniFlow"' in html
    for mini_id in ("stagePubMiniDraft", "stagePubMiniInReview", "stagePubMiniPublished"):
        assert f'id="{mini_id}"' in html
    assert ".pub-mini-flow" in css
    assert ".pub-mini-stage" in css
    assert "_updatePubMiniStages(" in js
    assert 'id="stageStepServedIcon"' in html
    assert "stageStepServedIcon" in js
    assert 'id="stageStepPublicationState"' not in html
