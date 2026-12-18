"""Button design contract: focus states, size ramp, clusters and CTA hierarchy.

Covers the regressions found by the button audit of the Clarity refresh:
outline buttons filling solid on focus, small joined controls falling back to
Bootstrap's legacy radius, section headers that could not wrap, and the two
button "design islands" (the ontology assistant FAB and the Graph Chat).
"""

from pathlib import Path
import re

import pytest

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
COMPONENTS_CSS = REPO_ROOT / "src/front/static/global/css/components.css"
MAIN_CSS = REPO_ROOT / "src/front/static/global/css/main.css"
ASSISTANT_CSS = REPO_ROOT / "src/front/static/ontology/css/ontology-assistant.css"
CHAT_CSS = REPO_ROOT / "src/front/static/query/css/query-chat.css"
MAP_PARTIAL = REPO_ROOT / "src/front/templates/partials/ontology/_ontology_map.html"
SETTINGS_HTML = REPO_ROOT / "src/front/templates/settings.html"
TEMPLATES_DIR = REPO_ROOT / "src/front/templates"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _strip_comments(css_text: str) -> str:
    return re.sub(r"/\*.*?\*/", "", css_text, flags=re.DOTALL)


def _blocks_for_selector(css_text: str, selector: str) -> list[str]:
    """Declaration bodies of every rule listing `selector` exactly."""
    blocks: list[str] = []
    for selectors, declarations in re.findall(
        r"([^{}]+)\{([^{}]*)\}", _strip_comments(css_text), flags=re.DOTALL
    ):
        if any(part.strip() == selector for part in selectors.split(",")):
            blocks.append(declarations)
    return blocks


def _has_declaration(blocks: list[str], prop: str, value: str) -> bool:
    return any(
        re.search(rf"\b{prop}\s*:\s*{value}\s*;", block, flags=re.IGNORECASE)
        for block in blocks
    )


# All non-Create action variants use the Share (or danger-Share) paint.
SHARE_BUTTON_VARIANTS = [
    ".btn-secondary",
    ".btn-success",
    ".btn-warning",
    ".btn-info",
    ".btn-outline-primary",
    ".btn-outline-secondary",
    ".btn-outline-success",
    ".btn-danger",
    ".btn-outline-danger",
]


@pytest.mark.parametrize("variant", SHARE_BUTTON_VARIANTS)
def test_unfilled_buttons_stay_unfilled_when_focused(variant):
    """Bootstrap's `:focus-visible` repaints a button with its hover palette,
    which for these variants is the solid fill the design drops. Focus must
    keep the Share white surface and carry the state in the ring alone."""
    css = _read(COMPONENTS_CSS)

    for state in (f"{variant}:focus", f"{variant}:focus-visible"):
        blocks = _blocks_for_selector(css, state)
        assert blocks, f"No focus rule pins {state}"
        assert _has_declaration(
            blocks, "background-color", r"var\(--db-surface-warm\)"
        ), f"{state} does not keep the Share resting background"

    ring_blocks = _blocks_for_selector(css, f"{variant}:focus")
    assert _has_declaration(ring_blocks, "box-shadow", r"var\(--db-focus-ring\)")


def test_outline_danger_keeps_its_red_lettering_on_focus():
    """Destructive Share keeps the danger label when focused."""
    css = _read(COMPONENTS_CSS)
    for selector in (".btn-outline-danger:focus", ".btn-danger:focus"):
        blocks = _blocks_for_selector(css, selector)
        assert _has_declaration(blocks, "color", r"var\(--db-status-danger\)")


def test_small_joined_controls_use_the_control_radius_token():
    """Bootstrap's `-sm` ramp sets `border-radius` as a property with enough
    specificity to beat the base rule, so small input groups fell back to its
    legacy 4px while full-size siblings used the token."""
    css = _read(MAIN_CSS)

    for selector in (
        ".input-group-sm > .form-control",
        ".form-control-sm",
    ):
        blocks = _blocks_for_selector(css, selector)
        assert blocks, f"No radius rule for {selector}"
        assert _has_declaration(blocks, "border-radius", r"var\(--db-radius-control\)")

    btn_blocks = _blocks_for_selector(css, ".input-group-sm > .btn")
    assert btn_blocks, "No radius rule for .input-group-sm > .btn"
    assert _has_declaration(btn_blocks, "border-radius", r"var\(--db-btn-radius\)")


def test_section_headers_wrap_their_control_cluster():
    """`justify-content-between` does not wrap: below a tablet the cluster used
    to push its last buttons off-screen."""
    css = _read(MAIN_CSS)

    assert _has_declaration(
        _blocks_for_selector(css, ".section-header.d-flex"), "flex-wrap", "wrap"
    )
    assert _has_declaration(
        _blocks_for_selector(css, ".section-header .d-flex"), "flex-wrap", "wrap"
    )


def test_grouped_buttons_become_pills_when_they_have_to_wrap():
    """A joined group cannot stay joined across rows — Bootstrap shrank its
    members instead, breaking labels into buttons three lines tall."""
    css = _strip_comments(_read(MAIN_CSS))

    media = re.search(
        r"@media\s*\(max-width:\s*767\.98px\)\s*\{(.*?)\n\}", css, flags=re.DOTALL
    )
    assert media, "No narrow-viewport block for section header groups"
    body = media.group(1)

    assert re.search(r"\.section-header\s+\.btn-group\s*\{[^}]*flex-wrap:\s*wrap", body)
    assert re.search(
        r"\.section-header\s+\.btn-group\s*>\s*\.btn\s*\{[^}]*"
        r"border-radius:\s*var\(--db-btn-radius\)",
        body,
        flags=re.DOTALL,
    )
    assert re.search(
        r"\.section-header\s+\.btn-group\s*>\s*\.btn\s*\{[^}]*white-space:\s*nowrap",
        body,
        flags=re.DOTALL,
    )


def test_ontology_assistant_opens_left_pane_from_canvas_top_left():
    """The AI Assistant trigger sits top-left inside the canvas (prominent,
    colored) and opens a docked left chat pane inside the canvas."""
    css = _read(ASSISTANT_CSS)
    partial = _read(MAP_PARTIAL)
    assert "assistant-fab" not in css
    assert "assistant-fab" not in partial
    assert 'id="mapToggleAssistant"' in partial
    # Declared inside the canvas shell (top-left trigger), not in the header toolbar.
    assert partial.index('id="mapToggleAssistant"') > partial.index("ob-split-shell")
    assert "btn btn-primary assistant-canvas-trigger" in partial
    assert ".assistant-canvas-trigger" in css
    assert "left: 0;" in css and "top: 0;" in css and "bottom: 0;" in css


def test_ontology_designer_select_toggle_is_in_the_display_cluster():
    """Select mode is a display/tool toggle, same cluster as grid."""
    partial = _read(MAP_PARTIAL)
    groups = re.findall(r'<div class="btn-group[^"]*"[^>]*>(.*?)</div>', partial, re.DOTALL)
    grouped = "".join(groups)
    assert 'id="mapToggleSelect"' in grouped
    assert 'id="mapToggleGrid"' in grouped
    start = grouped.index('id="mapToggleSelect"')
    tag = grouped[start:grouped.index(">", start)]
    assert 'aria-pressed="false"' in tag
    assert 'title="Select entities (or hold Ctrl/Cmd)"' in tag
    css = _read(REPO_ROOT / "src/front/static/ontology/css/ontology-map.css")
    assert "#ontology-map-container.map-select-mode" in css


def test_ontology_designer_grid_toggle_is_in_the_display_cluster():
    """Dot-grid visibility is a display toggle, same cluster as inheritance."""
    partial = _read(MAP_PARTIAL)
    css = _read(REPO_ROOT / "src/front/static/ontology/css/ontology-map.css")

    assert 'id="mapToggleGrid"' in partial
    groups = re.findall(r'<div class="btn-group[^"]*"[^>]*>(.*?)</div>', partial, re.DOTALL)
    grouped = "".join(groups)
    assert 'id="mapToggleGrid"' in grouped
    assert 'id="ontology-map-container"' in partial
    assert "map-grid-visible" in partial
    assert "#ontology-map-container.map-grid-visible" in css
    assert "radial-gradient" in css
    assert "background-size: 24px 24px" in css


def test_permission_hidden_buttons_stay_out_of_joined_groups():
    """`permissions.css` hides these outright for viewers; inside a group a
    hidden member leaves its neighbour with a squared edge."""
    partial = _read(MAP_PARTIAL)

    groups = re.findall(r'<div class="btn-group[^"]*"[^>]*>(.*?)</div>', partial, re.DOTALL)
    grouped = "".join(groups)
    for button_id in ("mapAutoAssignIcons", "mapToggleAssistant"):
        assert f'id="{button_id}"' in partial
        assert f'id="{button_id}"' not in grouped


def test_graph_chat_buttons_use_clarity_tokens():
    """The chat was styled on Databricks orange with its own focus ring."""
    css = _read(CHAT_CSS)

    assert "FF3621" not in css.upper()
    assert "255, 54, 33" not in css
    assert "#64748b" not in css.lower()
    # The header action defers to the global button contract, keeping only the
    # chat-specific icon size.
    assert ".graph-chat-header-actions .btn-outline-danger:hover" not in css
    assert _has_declaration(
        _blocks_for_selector(css, ".graph-chat-input-area .assistant-input-wrapper:focus-within"),
        "box-shadow",
        r"var\(--db-focus-ring\)",
    )


def test_graph_chat_panel_defers_to_shared_card_surface():
    """Graph Chat body must look like other sidebar cards — no custom chrome.

    The panel used a 3px ``::before`` stripe ending in ``--db-status-info``
    (blue) plus a harder border / shadow / 16px radius that diverged from
    ``.card`` in ``main.css`` (``.cursor/11`` §Section Body Surface).
    """
    css = _read(CHAT_CSS)
    html = _read(
        REPO_ROOT / "src/front/templates/partials/dtwin/_query_chat.html"
    )

    assert re.search(r'class="[^"]*\bcard\b[^"]*\bgraph-chat-container\b', html) or re.search(
        r'class="[^"]*\bgraph-chat-container\b[^"]*\bcard\b', html
    ), "graph-chat-container must also carry the shared .card class"
    assert "graph-chat-container::before" not in css
    assert "--db-status-info" not in css

    container_blocks = _blocks_for_selector(css, ".graph-chat-container")
    for prop in ("border", "border-radius", "box-shadow", "background"):
        assert not _has_declaration(container_blocks, prop, r"."), (
            f".graph-chat-container must not override .card {prop}"
        )
    # Borderless on the chat page only (Databricks page-panel style), scoped
    # under #chat-section so the bare `.graph-chat-container` rule stays clean.
    scoped = _blocks_for_selector(css, "#chat-section .graph-chat-container")
    assert _has_declaration(scoped, "border", r"none")
    assert _has_declaration(scoped, "background", r"transparent")
    assert _has_declaration(scoped, "box-shadow", r"none")


def test_settings_header_buttons_carry_the_small_size():
    """Section headers use `btn-sm`; without it these were 110px tall on a
    phone."""
    html = _read(SETTINGS_HTML)

    assert "btn btn-primary btn-save-settings" not in html
    assert "btn btn-sm btn-primary btn-save-settings" in html
    assert re.search(
        r'class="btn btn-sm btn-outline-primary" id="btnOpenProvisionModal"', html
    )


def test_lakehouse_save_is_on_the_section_title_row():
    """Lakehouse persists warehouse choice from the page title row, like
    Databricks/Neo4j Save — not from an Apply control next to the select."""
    html = _read(SETTINGS_HTML)
    section = re.search(
        r'id="delta-section".*?</div>\s*</div>\s*<!--\s*={5,}',
        html,
        flags=re.DOTALL,
    )
    assert section, "Could not isolate the Lakehouse settings section"
    body = section.group(0)
    header = re.search(
        r'<div class="section-header d-flex justify-content-between '
        r'align-items-center mb-4">(.*?)</div>\s*<div id="deltaSectionBanner"',
        body,
        flags=re.DOTALL,
    )
    assert header, "Lakehouse title row is not a shared section-header flex"
    header_html = header.group(1)
    assert "Lakehouse" in header_html
    assert 'id="btnApplyDeltaWarehouse"' in header_html
    assert re.search(
        r'<i class="bi bi-check-circle me-1"></i>\s*Save', header_html
    )
    assert "> Apply" not in header_html
    controls = re.search(
        r'id="deltaWarehouseControls"[^>]*>(.*?)</div>', body, flags=re.DOTALL
    )
    assert controls
    assert 'id="btnApplyDeltaWarehouse"' not in controls.group(1)


def test_no_button_is_hidden_with_an_inline_style():
    """Initial visibility belongs to a class, not a `style` attribute."""
    offenders = []
    for path in sorted(TEMPLATES_DIR.rglob("*.html")):
        for tag in re.findall(r"<button\b[^>]*>", _read(path), flags=re.DOTALL):
            if re.search(r'style="[^"]*display\s*:\s*none', tag):
                offenders.append(f"{path.relative_to(REPO_ROOT)}: {tag[:90]}")

    assert not offenders, "Buttons hidden with inline styles:\n" + "\n".join(offenders)


def test_section_header_primary_cta_is_the_right_most_button():
    """The rightmost button is the section's most important action, so a
    utility like the discussion shortcut never sits after it."""
    sections = {
        "partials/ontology/_ontology_entities.html": "ontology-edit-btn",
        "partials/ontology/_ontology_relationships.html": "ontology-edit-btn",
        "partials/ontology/_ontology_wizard.html": "wizardTopGenerateBtn",
        "partials/domain/_domain_metadata.html": "loadMetadataBtn",
        "partials/ontology/_ontology_cohorts.html": "cohortSaveBtn",
    }

    for relative_path, cta_marker in sections.items():
        html = _read(TEMPLATES_DIR / relative_path)
        assert "onto-discuss-btn" in html, relative_path
        assert html.index("onto-discuss-btn") < html.index(cta_marker), (
            f"{relative_path}: the discussion shortcut sits after the primary CTA"
        )
        # And the CTA is the filled variant, not another outline button.
        cta_tag = re.search(
            rf"<button[^>]*{re.escape(cta_marker)}[^>]*>", html, flags=re.DOTALL
        )
        assert cta_tag, relative_path
        assert "btn-primary" in cta_tag.group(0), (
            f"{relative_path}: primary CTA is not filled"
        )
